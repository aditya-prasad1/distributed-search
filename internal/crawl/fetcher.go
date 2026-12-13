package crawl

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"distributed-search/internal/model"
)

const (
	defaultUserAgent = "DistributedSearchBot/1.0 (+https://example.invalid/bot)"
	maxRobotsBytes   = 512 * 1024
	maxPageBytes     = 2 * 1024 * 1024
)

type FetchConfig struct {
	UserAgent string
	Timeout   time.Duration
	HostDelay time.Duration
	MaxBytes  int64
	RobotsTTL time.Duration
}

type Page struct {
	URL     string
	Title   string
	Content string
	Links   []string
}

type CrawlError struct {
	Err       error
	Permanent bool
}

func (e *CrawlError) Error() string { return e.Err.Error() }
func (e *CrawlError) Unwrap() error { return e.Err }

type Fetcher struct {
	client    *http.Client
	userAgent string
	maxBytes  int64
	hostDelay time.Duration
	robotsTTL time.Duration
	mu        sync.Mutex
	lastFetch map[string]time.Time
	robots    map[string]cachedRobots
}

type cachedRobots struct {
	rules     []robotRule
	expiresAt time.Time
}

func NewFetcher(config FetchConfig) (*Fetcher, error) {
	if config.UserAgent == "" {
		config.UserAgent = defaultUserAgent
	}
	if strings.ContainsAny(config.UserAgent, "\r\n") || len(config.UserAgent) > 256 {
		return nil, errors.New("crawler user agent is invalid")
	}
	if config.Timeout > 5*time.Minute {
		return nil, errors.New("crawler timeout cannot exceed 5 minutes")
	}
	if config.Timeout <= 0 {
		config.Timeout = 15 * time.Second
	}
	if config.HostDelay < 0 || config.HostDelay > 24*time.Hour {
		return nil, errors.New("crawler host delay must be between 0 and 24 hours")
	}
	if config.RobotsTTL <= 0 {
		config.RobotsTTL = time.Hour
	}
	if config.MaxBytes <= 0 || config.MaxBytes > maxPageBytes {
		config.MaxBytes = maxPageBytes
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           safeDialContext,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: config.Timeout,
		IdleConnTimeout:       30 * time.Second,
		MaxIdleConnsPerHost:   2,
	}
	fetcher := &Fetcher{
		userAgent: config.UserAgent, maxBytes: config.MaxBytes,
		hostDelay: config.HostDelay, robotsTTL: config.RobotsTTL,
		lastFetch: make(map[string]time.Time),
		robots:    make(map[string]cachedRobots),
	}
	fetcher.client = &http.Client{
		Transport: transport,
		Timeout:   config.Timeout,
		CheckRedirect: func(request *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return fetcher, nil
}

func (f *Fetcher) Fetch(ctx context.Context, rawURL string) (Page, error) {
	canonical, err := model.CanonicalizeURL(rawURL)
	if err != nil {
		return Page{}, &CrawlError{Err: err, Permanent: true}
	}
	parsed, _ := url.Parse(canonical)
	if err := validatePublicURL(ctx, parsed); err != nil {
		return Page{}, &CrawlError{Err: err, Permanent: true}
	}
	allowed, err := f.allowedByRobots(ctx, parsed)
	if err != nil {
		return Page{}, err
	}
	if !allowed {
		return Page{}, &CrawlError{Err: errors.New("robots.txt disallows this URL"), Permanent: true}
	}

	target := parsed
	var response *http.Response
	for redirectCount := 0; ; redirectCount++ {
		if err := f.waitForHost(ctx, target.Hostname()); err != nil {
			return Page{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return Page{}, &CrawlError{Err: err, Permanent: true}
		}
		request.Header.Set("User-Agent", f.userAgent)
		request.Header.Set("Accept", "text/html,application/xhtml+xml")
		response, err = f.client.Do(request)
		if err != nil {
			return Page{}, &CrawlError{Err: err}
		}
		if response.StatusCode < 300 || response.StatusCode >= 400 {
			break
		}
		location := response.Header.Get("Location")
		response.Body.Close()
		if location == "" {
			return Page{}, &CrawlError{Err: errors.New("redirect response has no Location header"), Permanent: true}
		}
		if redirectCount >= 5 {
			return Page{}, &CrawlError{Err: errors.New("too many redirects"), Permanent: true}
		}
		next, err := target.Parse(location)
		if err != nil {
			return Page{}, &CrawlError{Err: fmt.Errorf("parse redirect URL: %w", err), Permanent: true}
		}
		canonicalNext, err := model.CanonicalizeURL(next.String())
		if err != nil {
			return Page{}, &CrawlError{Err: fmt.Errorf("invalid redirect URL: %w", err), Permanent: true}
		}
		next, _ = url.Parse(canonicalNext)
		if err := validatePublicURL(ctx, next); err != nil {
			return Page{}, &CrawlError{Err: fmt.Errorf("unsafe redirect: %w", err), Permanent: true}
		}
		allowed, err := f.allowedByRobots(ctx, next)
		if err != nil {
			return Page{}, err
		}
		if !allowed {
			return Page{}, &CrawlError{Err: errors.New("robots.txt disallows redirect target"), Permanent: true}
		}
		target = next
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		permanent := response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != http.StatusTooManyRequests
		return Page{}, &CrawlError{
			Err:       fmt.Errorf("page request returned HTTP %d", response.StatusCode),
			Permanent: permanent,
		}
	}
	contentType := strings.ToLower(strings.TrimSpace(strings.Split(response.Header.Get("Content-Type"), ";")[0]))
	if contentType != "text/html" && contentType != "application/xhtml+xml" {
		return Page{}, &CrawlError{Err: fmt.Errorf("unsupported content type %q", contentType), Permanent: true}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, f.maxBytes+1))
	if err != nil {
		return Page{}, &CrawlError{Err: fmt.Errorf("read page response: %w", err)}
	}
	if int64(len(body)) > f.maxBytes {
		return Page{}, &CrawlError{Err: errors.New("page response exceeds configured size limit"), Permanent: true}
	}
	finalURL, err := model.CanonicalizeURL(response.Request.URL.String())
	if err != nil {
		return Page{}, &CrawlError{Err: fmt.Errorf("canonicalize final page URL: %w", err), Permanent: true}
	}
	page, err := extractPage(finalURL, body)
	if err != nil {
		return Page{}, &CrawlError{Err: err, Permanent: true}
	}
	return page, nil
}

func (f *Fetcher) allowedByRobots(ctx context.Context, target *url.URL) (bool, error) {
	hostKey := strings.ToLower(target.Host)
	f.mu.Lock()
	cached, exists := f.robots[hostKey]
	f.mu.Unlock()
	if !exists || time.Now().After(cached.expiresAt) {
		robotsURL := *target
		robotsURL.Path = "/robots.txt"
		robotsURL.RawPath = ""
		robotsURL.RawQuery = ""
		robotsURL.Fragment = ""
		var response *http.Response
		for redirectCount := 0; ; redirectCount++ {
			if err := f.waitForHost(ctx, robotsURL.Hostname()); err != nil {
				return false, err
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, robotsURL.String(), nil)
			if err != nil {
				return false, err
			}
			request.Header.Set("User-Agent", f.userAgent)
			response, err = f.client.Do(request)
			if err != nil {
				return false, &CrawlError{Err: fmt.Errorf("fetch robots.txt: %w", err)}
			}
			if response.StatusCode < 300 || response.StatusCode >= 400 {
				break
			}
			location := response.Header.Get("Location")
			response.Body.Close()
			if location == "" || redirectCount >= 5 {
				return false, &CrawlError{Err: errors.New("robots.txt redirect is invalid or exceeds the limit"), Permanent: true}
			}
			next, err := robotsURL.Parse(location)
			if err != nil {
				return false, &CrawlError{Err: fmt.Errorf("parse robots.txt redirect: %w", err), Permanent: true}
			}
			canonicalNext, err := model.CanonicalizeURL(next.String())
			if err != nil {
				return false, &CrawlError{Err: fmt.Errorf("invalid robots.txt redirect: %w", err), Permanent: true}
			}
			nextURL, _ := url.Parse(canonicalNext)
			robotsURL = *nextURL
			if err := validatePublicURL(ctx, &robotsURL); err != nil {
				return false, &CrawlError{Err: fmt.Errorf("unsafe robots.txt redirect: %w", err), Permanent: true}
			}
		}
		defer response.Body.Close()
		switch response.StatusCode {
		case http.StatusNotFound, http.StatusGone:
			cached.rules = nil
		case http.StatusOK:
			body, err := io.ReadAll(io.LimitReader(response.Body, maxRobotsBytes+1))
			if err != nil {
				return false, &CrawlError{Err: fmt.Errorf("read robots.txt: %w", err)}
			}
			if len(body) > maxRobotsBytes {
				return false, &CrawlError{Err: errors.New("robots.txt exceeds configured size limit"), Permanent: true}
			}
			cached.rules = parseRobots(string(body), f.userAgent)
		default:
			if response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests {
				return false, &CrawlError{Err: fmt.Errorf("robots.txt request returned HTTP %d", response.StatusCode)}
			}
			return false, &CrawlError{Err: fmt.Errorf("robots.txt request returned HTTP %d", response.StatusCode), Permanent: true}
		}
		f.mu.Lock()
		cached.expiresAt = time.Now().Add(f.robotsTTL)
		f.robots[hostKey] = cached
		f.mu.Unlock()
	}
	for _, rule := range cached.rules {
		if strings.HasPrefix(target.EscapedPath(), rule.path) {
			return rule.allow, nil
		}
	}
	return true, nil
}

type robotRule struct {
	path  string
	allow bool
}

func parseRobots(content, userAgent string) []robotRule {
	type group struct {
		agents []string
		rules  []robotRule
	}
	groups := make([]group, 0)
	current := group{}
	hasRules := false
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		name, value := strings.ToLower(strings.TrimSpace(parts[0])), strings.TrimSpace(parts[1])
		switch name {
		case "user-agent":
			if hasRules {
				groups = append(groups, current)
				current = group{}
				hasRules = false
			}
			current.agents = append(current.agents, strings.ToLower(value))
		case "allow", "disallow":
			if len(current.agents) == 0 || value == "" {
				continue
			}
			hasRules = true
			current.rules = append(current.rules, robotRule{path: value, allow: name == "allow"})
		}
	}
	if len(current.agents) > 0 {
		groups = append(groups, current)
	}

	lowerAgent := strings.ToLower(userAgent)
	bestSpecificity := -1
	rules := make([]robotRule, 0)
	for _, candidate := range groups {
		for _, agent := range candidate.agents {
			if agent == "*" {
				if bestSpecificity < 0 {
					bestSpecificity = 0
					rules = append(rules, candidate.rules...)
				}
			} else if strings.Contains(lowerAgent, agent) && len(agent) > bestSpecificity {
				bestSpecificity = len(agent)
				rules = append([]robotRule(nil), candidate.rules...)
			} else if strings.Contains(lowerAgent, agent) && len(agent) == bestSpecificity {
				rules = append(rules, candidate.rules...)
			}
		}
	}
	sort.SliceStable(rules, func(i, j int) bool {
		if len(rules[i].path) == len(rules[j].path) {
			return rules[i].allow && !rules[j].allow
		}
		return len(rules[i].path) > len(rules[j].path)
	})
	return rules
}

func (f *Fetcher) waitForHost(ctx context.Context, host string) error {
	if f.hostDelay <= 0 {
		return nil
	}
	f.mu.Lock()
	last := f.lastFetch[strings.ToLower(host)]
	wait := time.Until(last.Add(f.hostDelay))
	f.lastFetch[strings.ToLower(host)] = time.Now().Add(wait)
	f.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func safeDialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve crawl host: %w", err)
	}
	var lastErr error
	for _, resolved := range ips {
		ip := resolved.IP
		if !isPublicIP(ip) {
			continue
		}
		dialer := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		connection, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return connection, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return nil, fmt.Errorf("connect to public crawl destination: %w", lastErr)
	}
	return nil, errors.New("crawl destination resolves only to non-public IP addresses")
}

func validatePublicURL(ctx context.Context, target *url.URL) error {
	if target.Scheme != "http" && target.Scheme != "https" {
		return errors.New("only HTTP and HTTPS crawl URLs are allowed")
	}
	host := target.Hostname()
	if host == "" || target.User != nil {
		return errors.New("crawl URL must have a host and must not contain credentials")
	}
	if ip := net.ParseIP(host); ip != nil {
		if !isPublicIP(ip) {
			return errors.New("crawl destination IP is not public")
		}
		return nil
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return fmt.Errorf("resolve crawl URL host: %w", err)
	}
	for _, resolved := range ips {
		if isPublicIP(resolved.IP) {
			return nil
		}
	}
	return errors.New("crawl destination resolves only to non-public IP addresses")
}

var blockedNetworks = func() []*net.IPNet {
	values := []string{
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8",
		"169.254.0.0/16", "172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24",
		"192.88.99.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24",
		"203.0.113.0/24", "224.0.0.0/4", "240.0.0.0/4", "::/128", "::1/128",
		"64:ff9b::/96", "100::/64", "2001::/23", "2001:db8::/32", "2002::/16",
		"fc00::/7", "fe80::/10", "ff00::/8",
	}
	networks := make([]*net.IPNet, 0, len(values))
	for _, value := range values {
		_, network, _ := net.ParseCIDR(value)
		networks = append(networks, network)
	}
	return networks
}()

func isPublicIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ipv4 := ip.To4(); ipv4 != nil {
		ip = ipv4
	}
	for _, network := range blockedNetworks {
		if network.Contains(ip) {
			return false
		}
	}
	return ip.IsGlobalUnicast()
}

func extractPage(pageURL string, body []byte) (Page, error) {
	base, err := url.Parse(pageURL)
	if err != nil {
		return Page{}, fmt.Errorf("parse page URL: %w", err)
	}
	page := Page{URL: pageURL}
	var text strings.Builder
	source := string(body)
	inTitle := false
	inHead := false
	rawTextTag := ""
	for position := 0; position < len(source); {
		if rawTextTag != "" {
			closing := strings.Index(strings.ToLower(source[position:]), "</"+rawTextTag)
			if closing < 0 {
				break
			}
			position += closing
		}
		if source[position] != '<' {
			nextTag := strings.IndexByte(source[position:], '<')
			if nextTag < 0 {
				nextTag = len(source) - position
			}
			value := html.UnescapeString(source[position : position+nextTag])
			if inTitle {
				page.Title += value
			} else if !inHead && rawTextTag == "" {
				value = strings.TrimSpace(value)
				if value != "" {
					if text.Len() > 0 {
						text.WriteByte(' ')
					}
					text.WriteString(value)
				}
			}
			position += nextTag
			continue
		}
		if strings.HasPrefix(source[position:], "<!--") {
			end := strings.Index(source[position+4:], "-->")
			if end < 0 {
				break
			}
			position += 4 + end + 3
			continue
		}
		end, ok := htmlTagEnd(source, position+1)
		if !ok {
			if !inHead && rawTextTag == "" {
				text.WriteString(html.UnescapeString(source[position:]))
			}
			break
		}
		tag := parseHTMLTag(source[position+1 : end])
		position = end + 1
		if tag.name == "" || tag.declaration {
			continue
		}
		if tag.closing {
			switch tag.name {
			case "title":
				inTitle = false
			case "head":
				inHead = false
			}
			if tag.name == rawTextTag {
				rawTextTag = ""
			}
			continue
		}
		switch tag.name {
		case "head":
			inHead = true
		case "body":
			inHead = false
		case "title":
			inTitle = true
		case "script", "style", "noscript", "svg", "template":
			rawTextTag = tag.name
		case "a":
			if href, exists := tag.attributes["href"]; exists {
				link, err := base.Parse(strings.TrimSpace(href))
				if err == nil && (link.Scheme == "http" || link.Scheme == "https") {
					canonical, err := model.CanonicalizeURL(link.String())
					if err == nil && canonical != pageURL && len(page.Links) < 1000 {
						page.Links = append(page.Links, canonical)
					}
				}
			}
		}
	}
	page.Title = strings.TrimSpace(page.Title)
	page.Content = strings.Join(strings.Fields(text.String()), " ")
	page.Links = uniqueStrings(page.Links)
	if page.Title == "" && page.Content == "" {
		return Page{}, errors.New("page contains no indexable text")
	}
	return page, nil
}

type htmlTag struct {
	name        string
	closing     bool
	declaration bool
	attributes  map[string]string
}

func htmlTagEnd(source string, start int) (int, bool) {
	var quote byte
	for index := start; index < len(source); index++ {
		switch source[index] {
		case '\'', '"':
			if quote == 0 {
				quote = source[index]
			} else if quote == source[index] {
				quote = 0
			}
		case '>':
			if quote == 0 {
				return index, true
			}
		}
	}
	return 0, false
}

func parseHTMLTag(source string) htmlTag {
	tag := htmlTag{attributes: make(map[string]string)}
	source = strings.TrimSpace(source)
	if source == "" {
		return tag
	}
	if source[0] == '!' || source[0] == '?' {
		tag.declaration = true
		return tag
	}
	if source[0] == '/' {
		tag.closing = true
		source = strings.TrimSpace(source[1:])
	}
	nameEnd := 0
	for nameEnd < len(source) && !isHTMLSpace(source[nameEnd]) && source[nameEnd] != '/' {
		nameEnd++
	}
	tag.name = strings.ToLower(source[:nameEnd])
	position := nameEnd
	for position < len(source) {
		for position < len(source) && (isHTMLSpace(source[position]) || source[position] == '/') {
			position++
		}
		start := position
		for position < len(source) && !isHTMLSpace(source[position]) && source[position] != '=' && source[position] != '/' {
			position++
		}
		if start == position {
			break
		}
		name := strings.ToLower(source[start:position])
		for position < len(source) && isHTMLSpace(source[position]) {
			position++
		}
		value := ""
		if position < len(source) && source[position] == '=' {
			position++
			for position < len(source) && isHTMLSpace(source[position]) {
				position++
			}
			if position < len(source) && (source[position] == '\'' || source[position] == '"') {
				quote := source[position]
				position++
				start = position
				for position < len(source) && source[position] != quote {
					position++
				}
				value = source[start:position]
				if position < len(source) {
					position++
				}
			} else {
				start = position
				for position < len(source) && !isHTMLSpace(source[position]) {
					position++
				}
				value = source[start:position]
			}
		}
		if _, exists := tag.attributes[name]; !exists {
			tag.attributes[name] = html.UnescapeString(value)
		}
	}
	return tag
}

func isHTMLSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\n' || value == '\r' || value == '\f'
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}
