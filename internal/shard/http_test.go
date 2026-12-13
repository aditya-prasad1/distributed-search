package shard

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

func TestShardHTTPIngestsAndSearchesWithGenerationCheck(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "documents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	server := httptest.NewServer(NewHandler(store))
	defer server.Close()

	body := `{"documents":[{"id":"doc-1","title":"Distributed Search","content":"BM25 ranking"}]}`
	response, err := http.Post(server.URL+"/documents", "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /documents status = %d, want 200", response.StatusCode)
	}

	response, err = http.Get(server.URL + "/query-stats?q=distributed")
	if err != nil {
		t.Fatal(err)
	}
	var stats search.QueryStats
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /query-stats status = %d, want 200", response.StatusCode)
	}
	global := search.MergeQueryStats([]search.QueryStats{stats}, "distributed")
	requestBody, err := json.Marshal(map[string]interface{}{
		"query":               "distributed",
		"stats":               global,
		"expected_generation": stats.Generation,
		"limit":               10,
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.Post(server.URL+"/search", "application/json", bytes.NewReader(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Hits      []search.Hit `json:"hits"`
		TotalHits int          `json:"total_hits"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || len(result.Hits) != 1 || result.TotalHits != 1 || result.Hits[0].Document.ID != "doc-1" {
		t.Fatalf("POST /search status=%d hits=%+v", response.StatusCode, result.Hits)
	}

	if _, err := store.Upsert(model.Document{ID: "doc-2", Title: "Another distributed page"}); err != nil {
		t.Fatal(err)
	}
	response, err = http.Post(server.URL+"/search", "application/json", bytes.NewReader(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("stale POST /search status = %d, want 409", response.StatusCode)
	}
}

func TestShardHTTPRejectsInvalidSearchStats(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "documents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler := NewHandler(store)
	request := httptest.NewRequest(http.MethodPost, "/search", bytes.NewBufferString(
		`{"query":"term","stats":{"document_count":1,"average_document_length":1,"document_frequency":{"term":2}},"limit":1}`,
	))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("POST /search status = %d, want 400", response.Code)
	}
}

func TestShardHTTPExposesVectorStatsAndSemanticResults(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "documents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	handler := NewHandler(store)
	ingest := httptest.NewRequest(http.MethodPost, "/documents", bytes.NewBufferString(
		`{"documents":[{"id":"close","title":"close","embedding":[0.9,0.1]},{"id":"far","title":"far","embedding":[0.1,0.9]}]}`,
	))
	ingest.Header.Set("Content-Type", "application/json")
	ingested := httptest.NewRecorder()
	handler.ServeHTTP(ingested, ingest)
	if ingested.Code != http.StatusOK {
		t.Fatalf("POST /documents status = %d, body=%s", ingested.Code, ingested.Body.String())
	}

	statsResponse := httptest.NewRecorder()
	handler.ServeHTTP(statsResponse, httptest.NewRequest(http.MethodGet, "/vector-stats", nil))
	var stats search.VectorStats
	if err := json.NewDecoder(statsResponse.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if statsResponse.Code != http.StatusOK || stats.DocumentCount != 2 || stats.Dimensions != 2 {
		t.Fatalf("GET /vector-stats status=%d stats=%+v", statsResponse.Code, stats)
	}

	body, err := json.Marshal(map[string]interface{}{
		"vector": []float32{1, 0}, "expected_generation": stats.Generation, "limit": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/semantic-search", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var result struct {
		Hits      []search.Hit `json:"hits"`
		TotalHits int          `json:"total_hits"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || result.TotalHits != 2 || len(result.Hits) != 1 || result.Hits[0].Document.ID != "close" {
		t.Fatalf("POST /semantic-search status=%d result=%+v", response.Code, result)
	}
}
