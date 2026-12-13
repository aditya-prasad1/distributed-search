package embedding

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOllamaClientRequestsOneValidatedEmbedding(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/embed" {
			t.Errorf("request = %s %s, want POST /api/embed", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if !strings.Contains(string(body), `"model":"all-minilm"`) ||
			!strings.Contains(string(body), `"input":"meaning"`) {
			t.Errorf("unexpected request body: %s", body)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embeddings":[[0.6,0.8]]}`))
	}))
	defer server.Close()

	client, err := NewOllamaClient(server.URL, "all-minilm", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	vector, err := client.Embed(context.Background(), " meaning ")
	if err != nil {
		t.Fatal(err)
	}
	if len(vector) != 2 || vector[0] != 0.6 || vector[1] != 0.8 {
		t.Fatalf("unexpected vector: %#v", vector)
	}
}

func TestOllamaClientRejectsBadEndpointAndResponse(t *testing.T) {
	if _, err := NewOllamaClient("file:///tmp/model", "all-minilm", time.Second); err == nil {
		t.Fatal("NewOllamaClient accepted a non-HTTP endpoint")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"embeddings":[[0,0]]}`))
	}))
	defer server.Close()
	client, err := NewOllamaClient(server.URL, "all-minilm", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Embed(context.Background(), "text"); err == nil {
		t.Fatal("Embed accepted an all-zero vector")
	}
}
