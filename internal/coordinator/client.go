package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

type Shard struct {
	URL    string `json:"url"`
	client *http.Client
}

type HTTPError struct {
	StatusCode int
	Message    string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

func NewShard(rawURL string, timeout time.Duration) (Shard, error) {
	rawURL = strings.TrimRight(strings.TrimSpace(rawURL), "/")
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil {
		return Shard{}, fmt.Errorf("invalid shard URL %q", rawURL)
	}
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return Shard{URL: rawURL, client: &http.Client{Timeout: timeout}}, nil
}

func (s Shard) getJSON(ctx context.Context, route string, destination interface{}) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL+route, nil)
	if err != nil {
		return err
	}
	return s.doJSON(request, destination)
}

func (s Shard) postJSON(ctx context.Context, route string, body interface{}, destination interface{}) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode shard request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+route, bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	return s.doJSON(request, destination)
}

func (s Shard) doJSON(request *http.Request, destination interface{}) error {
	response, err := s.client.Do(request)
	if err != nil {
		return fmt.Errorf("request shard %s: %w", s.URL, err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("shard %s returned: %w", s.URL, &HTTPError{
			StatusCode: response.StatusCode,
			Message:    strings.TrimSpace(string(message)),
		})
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 8*1024*1024)).Decode(destination); err != nil {
		return fmt.Errorf("decode response from shard %s: %w", s.URL, err)
	}
	return nil
}

func (s Shard) Health(ctx context.Context) error {
	var response map[string]string
	return s.getJSON(ctx, "/health", &response)
}

func (s Shard) Stats(ctx context.Context) (search.QueryStats, error) {
	var response struct {
		DocumentCount  int    `json:"document_count"`
		TotalDocLength int64  `json:"total_document_length"`
		Generation     uint64 `json:"generation"`
	}
	err := s.getJSON(ctx, "/stats", &response)
	return search.QueryStats{
		DocumentCount:  response.DocumentCount,
		TotalDocLength: response.TotalDocLength,
		Generation:     response.Generation,
	}, err
}

func (s Shard) VectorStats(ctx context.Context) (search.VectorStats, error) {
	var response search.VectorStats
	err := s.getJSON(ctx, "/vector-stats", &response)
	return response, err
}

func (s Shard) QueryStats(ctx context.Context, query string) (search.QueryStats, error) {
	target := s.URL + "/query-stats?q=" + url.QueryEscape(query)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return search.QueryStats{}, err
	}
	var response search.QueryStats
	err = s.doJSON(request, &response)
	return response, err
}

type shardSearchRequest struct {
	Query              string             `json:"query"`
	Stats              search.GlobalStats `json:"stats"`
	ExpectedGeneration uint64             `json:"expected_generation"`
	Limit              int                `json:"limit"`
}

type shardSearchResponse struct {
	Hits      []search.Hit `json:"hits"`
	TotalHits int          `json:"total_hits"`
}

func (s Shard) Search(ctx context.Context, query string, stats search.GlobalStats, generation uint64, limit int) (shardSearchResponse, error) {
	var response shardSearchResponse
	err := s.postJSON(ctx, "/search", shardSearchRequest{
		Query: query, Stats: stats, ExpectedGeneration: generation, Limit: limit,
	}, &response)
	return response, err
}

type shardSemanticSearchRequest struct {
	Vector             []float32 `json:"vector"`
	ExpectedGeneration uint64    `json:"expected_generation"`
	Limit              int       `json:"limit"`
}

func (s Shard) SemanticSearch(ctx context.Context, vector []float32, generation uint64, limit int) (shardSearchResponse, error) {
	var response shardSearchResponse
	err := s.postJSON(ctx, "/semantic-search", shardSemanticSearchRequest{
		Vector: vector, ExpectedGeneration: generation, Limit: limit,
	}, &response)
	return response, err
}

func (s Shard) Upsert(ctx context.Context, doc model.Document) error {
	return s.postJSON(ctx, "/documents", map[string]interface{}{
		"documents": []model.Document{doc},
	}, &map[string]int{})
}
