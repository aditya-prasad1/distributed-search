package crawl

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func TestExtractPageSeparatesTitleAndVisibleText(t *testing.T) {
	page, err := extractPage("https://example.test/start", []byte(`
		<html><head><title>Search Page</title><script>hidden secret</script></head>
		<body><h1>Distributed Search</h1><p>Visible content</p>
		<a href="/next#section">Next</a><a href="/next#other">Duplicate</a>
		<a href="javascript:alert(1)">Unsafe</a></body></html>`))
	if err != nil {
		t.Fatal(err)
	}
	if page.Title != "Search Page" || !strings.Contains(page.Content, "Visible content") ||
		strings.Contains(page.Content, "hidden secret") || strings.Contains(page.Content, "Search Page") {
		t.Fatalf("unexpected extracted page: %+v", page)
	}
	if len(page.Links) != 1 || page.Links[0] != "https://example.test/next" {
		t.Fatalf("unexpected extracted links: %#v", page.Links)
	}
}

func TestRobotsRulesUseMostSpecificMatchAndAllowWinsTie(t *testing.T) {
	wildcardRules := parseRobots(`
		User-agent: *
		Disallow: /private
		Allow: /private/open
	`, "OtherBot")
	specificRules := parseRobots(`
		User-agent: *
		Disallow: /private
		User-agent: DistributedSearchBot
		Disallow: /special
	`, defaultUserAgent)
	wildcardTests := []struct {
		path string
		want bool
	}{
		{"/private/data", false},
		{"/private/open/page", true},
		{"/public", true},
	}
	for _, test := range wildcardTests {
		allowed := true
		for _, rule := range wildcardRules {
			if strings.HasPrefix(test.path, rule.path) {
				allowed = rule.allow
				break
			}
		}
		if allowed != test.want {
			t.Errorf("robots decision for %q = %v, want %v", test.path, allowed, test.want)
		}
	}
	allowed := true
	for _, rule := range specificRules {
		if strings.HasPrefix("/special/page", rule.path) {
			allowed = rule.allow
			break
		}
	}
	if allowed {
		t.Error("specific user-agent disallow rule was ignored")
	}
}

func TestCrawlerRejectsNonPublicAddresses(t *testing.T) {
	for _, rawURL := range []string{
		"http://127.0.0.1/",
		"http://10.1.2.3/",
		"http://169.254.169.254/",
		"http://[::1]/",
	} {
		parsed, err := url.Parse(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		if err := validatePublicURL(context.Background(), parsed); err == nil {
			t.Errorf("validatePublicURL(%q) succeeded, want private target rejection", rawURL)
		}
	}
}

func TestFetcherRejectsInvalidUserAgentAndOversizedLimit(t *testing.T) {
	if _, err := NewFetcher(FetchConfig{UserAgent: "bad\r\nagent"}); err == nil {
		t.Fatal("NewFetcher accepted a newline in User-Agent")
	}
	fetcher, err := NewFetcher(FetchConfig{MaxBytes: maxPageBytes + 1})
	if err != nil {
		t.Fatal(err)
	}
	if fetcher.maxBytes != maxPageBytes {
		t.Fatalf("MaxBytes = %d, want bounded %d", fetcher.maxBytes, maxPageBytes)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestFetcherRejectsRedirectToPrivateAddress(t *testing.T) {
	fetcher, err := NewFetcher(FetchConfig{})
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	fetcher.client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		requests++
		status := http.StatusNotFound
		header := make(http.Header)
		if request.URL.Path != "/robots.txt" {
			status = http.StatusFound
			header.Set("Location", "http://127.0.0.1/admin")
		}
		return &http.Response{
			StatusCode: status,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    request,
		}, nil
	})
	_, err = fetcher.Fetch(context.Background(), "http://8.8.8.8/start")
	var crawlErr *CrawlError
	if !errors.As(err, &crawlErr) || !crawlErr.Permanent || !strings.Contains(err.Error(), "not public") {
		t.Fatalf("Fetch error = %v, want permanent private-address redirect rejection", err)
	}
	if requests != 2 {
		t.Fatalf("made %d requests, want robots request and original page only", requests)
	}
}

func TestFetcherReadsRobotsAndExtractsPageWithoutExternalNetwork(t *testing.T) {
	fetcher, err := NewFetcher(FetchConfig{})
	if err != nil {
		t.Fatal(err)
	}
	requests := make([]string, 0)
	fetcher.client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		requests = append(requests, request.URL.Path)
		status := http.StatusNotFound
		header := make(http.Header)
		body := ""
		if request.URL.Path == "/page" {
			status = http.StatusOK
			header.Set("Content-Type", "text/html; charset=utf-8")
			body = "<html><head><title>Fetched</title></head><body><p>Searchable body</p></body></html>"
		}
		return &http.Response{
			StatusCode: status,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    request,
		}, nil
	})
	page, err := fetcher.Fetch(context.Background(), "http://8.8.8.8/page")
	if err != nil {
		t.Fatal(err)
	}
	if page.Title != "Fetched" || page.Content != "Searchable body" {
		t.Fatalf("unexpected fetched page: %+v", page)
	}
	if len(requests) != 2 || requests[0] != "/robots.txt" || requests[1] != "/page" {
		t.Fatalf("requests = %#v, want robots then page", requests)
	}
}
