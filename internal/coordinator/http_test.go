package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"distributed-search/internal/crawl"
	"distributed-search/internal/model"
)

func TestCoordinatorHTTPIngestsAndSearchesDocuments(t *testing.T) {
	service := testCoordinator(t, 2)
	server := httptest.NewServer(NewHandler(service))
	defer server.Close()

	requestBody := `{"documents":[{"id":"doc-1","title":"Distributed Search","content":"BM25 ranking"}]}`
	response, err := http.Post(server.URL+"/documents", "application/json", bytes.NewBufferString(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /documents status = %d, want 200", response.StatusCode)
	}

	response, err = http.Get(server.URL + "/search?q=distributed&page=1&size=10")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		TotalHits int `json:"total_hits"`
		Results   []struct {
			Document model.Document `json:"document"`
		} `json:"results"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || result.TotalHits != 1 || len(result.Results) != 1 {
		t.Fatalf("GET /search status=%d result=%+v", response.StatusCode, result)
	}
}

func TestCoordinatorHTTPRejectsInvalidSearchParameters(t *testing.T) {
	service := testCoordinator(t, 1)
	handler := NewHandler(service)
	for _, target := range []string{
		"/search",
		"/search?q=term&page=0",
		"/search?q=term&size=101",
	} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Errorf("GET %s status = %d, want 400", target, response.Code)
		}
	}
}

func TestCoordinatorHealthReportsDegradedCluster(t *testing.T) {
	service := testCoordinator(t, 1)
	service.shards = append(service.shards, unavailableShard(t))
	status, shards := service.Health(context.Background())
	if status != http.StatusServiceUnavailable || len(shards) != 2 {
		t.Fatalf("Health() = (%d, %d shards), want 503 and 2 shards", status, len(shards))
	}
}

func TestCrawlerWorkerRoutesRequireBearerToken(t *testing.T) {
	service := testCoordinator(t, 1)
	queue, err := crawl.OpenQueue(crawl.QueueConfig{Path: filepath.Join(t.TempDir(), "crawl.jsonl")})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	service.queue = queue
	service.workerToken = "test-worker-token-32bytes-long"
	handler := NewHandler(service)

	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodPost, "/internal/crawl/claim", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized claim status = %d, want 401", unauthorized.Code)
	}
	authorizedRequest := httptest.NewRequest(http.MethodPost, "/internal/crawl/claim", nil)
	authorizedRequest.Header.Set("Authorization", "Bearer test-worker-token-32bytes-long")
	authorized := httptest.NewRecorder()
	handler.ServeHTTP(authorized, authorizedRequest)
	if authorized.Code != http.StatusOK {
		t.Fatalf("authorized claim status = %d, want 200", authorized.Code)
	}
}

func TestSemanticHybridAndExplicitVectorRoutes(t *testing.T) {
	service := testCoordinator(t, 2)
	service.embedder = testEmbedder(func(string) []float32 { return []float32{1, 0} })
	if err := service.Upsert(context.Background(), model.Document{ID: "vector-doc", Title: "semantic"}); err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(service)

	for _, target := range []string{
		"/semantic?q=related%20idea",
		"/hybrid?q=semantic&alpha=0.4",
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))
		if response.Code != http.StatusOK {
			t.Errorf("GET %s status=%d body=%s", target, response.Code, response.Body.String())
		}
	}

	body := `{"vector":[1,0],"page":1,"size":10}`
	vectorRequest := httptest.NewRequest(http.MethodPost, "/vector-search", bytes.NewBufferString(body))
	vectorRequest.Header.Set("Content-Type", "application/json")
	vectorResponse := httptest.NewRecorder()
	handler.ServeHTTP(vectorResponse, vectorRequest)
	if vectorResponse.Code != http.StatusOK {
		t.Fatalf("POST /vector-search status=%d body=%s", vectorResponse.Code, vectorResponse.Body.String())
	}

	invalidWeight := httptest.NewRecorder()
	handler.ServeHTTP(invalidWeight, httptest.NewRequest(http.MethodGet, "/hybrid?q=semantic&alpha=NaN", nil))
	if invalidWeight.Code != http.StatusBadRequest {
		t.Fatalf("invalid hybrid alpha status=%d, want 400", invalidWeight.Code)
	}
}

func TestSemanticRouteExplainsMissingOllamaConfiguration(t *testing.T) {
	handler := NewHandler(testCoordinator(t, 1))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/semantic?q=meaning", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /semantic status=%d, want 503", response.Code)
	}
}
