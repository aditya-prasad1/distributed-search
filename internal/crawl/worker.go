package crawl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type PageFetcher interface {
	Fetch(context.Context, string) (Page, error)
}

type WorkerConfig struct {
	CoordinatorURL string
	Token          string
	PollInterval   time.Duration
	RequestTimeout time.Duration
}

type Worker struct {
	baseURL      string
	token        string
	pollInterval time.Duration
	client       *http.Client
	fetcher      PageFetcher
}

func NewWorker(config WorkerConfig, fetcher PageFetcher) (*Worker, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(config.CoordinatorURL), "/")
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil {
		return nil, errors.New("crawler coordinator URL must be an HTTP(S) URL without credentials")
	}
	if config.Token == "" {
		return nil, errors.New("crawler worker token is required")
	}
	if len(config.Token) < 16 || len(config.Token) > 256 {
		return nil, errors.New("crawler worker token must be between 16 and 256 bytes")
	}
	for _, character := range config.Token {
		if character < 0x21 || character > 0x7e {
			return nil, errors.New("crawler worker token must contain visible ASCII characters only")
		}
	}
	if fetcher == nil {
		return nil, errors.New("crawler page fetcher is required")
	}
	if config.PollInterval <= 0 {
		config.PollInterval = time.Second
	}
	if config.RequestTimeout <= 0 {
		config.RequestTimeout = 20 * time.Second
	}
	return &Worker{
		baseURL: baseURL, token: config.Token, pollInterval: config.PollInterval,
		client: &http.Client{Timeout: config.RequestTimeout}, fetcher: fetcher,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		worked, err := w.RunOnce(ctx)
		if err != nil {
			return err
		}
		if worked {
			continue
		}
		timer := time.NewTimer(w.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	var response struct {
		Task *Task `json:"task"`
	}
	if err := w.requestJSON(ctx, http.MethodPost, "/internal/crawl/claim", nil, &response); err != nil {
		return false, fmt.Errorf("claim crawl task: %w", err)
	}
	if response.Task == nil {
		return false, nil
	}

	page, fetchErr := w.fetcher.Fetch(ctx, response.Task.URL)
	request := struct {
		URL         string   `json:"url"`
		DocumentURL string   `json:"document_url,omitempty"`
		LeaseToken  string   `json:"lease_token"`
		Title       string   `json:"title,omitempty"`
		Content     string   `json:"content,omitempty"`
		Links       []string `json:"links,omitempty"`
		Error       string   `json:"error,omitempty"`
		Permanent   bool     `json:"permanent,omitempty"`
	}{
		URL: response.Task.URL, LeaseToken: response.Task.LeaseToken,
	}
	if fetchErr != nil {
		request.Error = fetchErr.Error()
		var crawlErr *CrawlError
		request.Permanent = errors.As(fetchErr, &crawlErr) && crawlErr.Permanent
	} else {
		request.DocumentURL = page.URL
		request.Title = page.Title
		request.Content = page.Content
		request.Links = page.Links
	}
	if err := w.requestJSON(ctx, http.MethodPost, "/internal/crawl/complete", request, &map[string]string{}); err != nil {
		return true, fmt.Errorf("report crawl result: %w", err)
	}
	return true, nil
}

func (w *Worker) requestJSON(ctx context.Context, method, route string, body interface{}, destination interface{}) error {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode crawler request: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, w.baseURL+route, reader)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+w.token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := w.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("coordinator returned HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(message)))
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 8*1024*1024)).Decode(destination); err != nil {
		return fmt.Errorf("decode coordinator response: %w", err)
	}
	return nil
}
