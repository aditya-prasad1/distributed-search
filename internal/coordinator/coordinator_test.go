package coordinator

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
	"distributed-search/internal/shard"
)

type testEmbedder func(string) []float32

func (e testEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	return e(text), nil
}

func testCoordinator(t *testing.T, shardCount int) *Coordinator {
	t.Helper()
	shards := make([]Shard, 0, shardCount)
	for idx := 0; idx < shardCount; idx++ {
		store, err := shard.OpenStore(filepath.Join(t.TempDir(), "documents.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		server := httptest.NewServer(shard.NewHandler(store))
		t.Cleanup(server.Close)
		client, err := NewShard(server.URL, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		shards = append(shards, client)
	}
	service, err := New(Config{
		Shards: shards, CacheEntries: 10,
		CacheTTL: time.Minute, RequestLimit: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func unavailableShard(t *testing.T) Shard {
	t.Helper()
	shard, err := NewShard("http://127.0.0.1:1", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return shard
}

func TestCoordinatorPartitionsAndGloballyRanksPaginatedResults(t *testing.T) {
	service := testCoordinator(t, 3)
	ctx := context.Background()
	documents := []model.Document{
		{ID: "one", Title: "distributed search", Content: "search engine"},
		{ID: "two", Title: "search", Content: "distributed search"},
		{ID: "three", Title: "distributed", Content: "search"},
	}
	for _, doc := range documents {
		if err := service.Upsert(ctx, doc); err != nil {
			t.Fatal(err)
		}
	}

	firstPage, err := service.Search(ctx, "DISTRIBUTED search", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	secondPage, err := service.Search(ctx, "distributed search", 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if firstPage.TotalHits != 3 || len(firstPage.Results) != 2 || len(secondPage.Results) != 1 {
		t.Fatalf("unexpected pagination: first=%+v second=%+v", firstPage, secondPage)
	}
	if firstPage.Results[0].Document.ID == secondPage.Results[0].Document.ID ||
		firstPage.Results[1].Document.ID == secondPage.Results[0].Document.ID {
		t.Fatalf("results duplicated across pages: first=%+v second=%+v", firstPage.Results, secondPage.Results)
	}
}

func TestCoordinatorCacheHitAndWriteInvalidation(t *testing.T) {
	service := testCoordinator(t, 2)
	ctx := context.Background()
	if err := service.Upsert(ctx, model.Document{ID: "a", Title: "cache term"}); err != nil {
		t.Fatal(err)
	}
	first, err := service.Search(ctx, "cache term", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := service.Search(ctx, "cache term", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if cached.Cache != true || len(first.Results) != 1 || len(cached.Results) != 1 {
		t.Fatalf("expected second response to be a cache hit: first=%+v second=%+v", first, cached)
	}
	if err := service.Upsert(ctx, model.Document{ID: "b", Title: "cache term"}); err != nil {
		t.Fatal(err)
	}
	afterWrite, err := service.Search(ctx, "cache term", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if afterWrite.Cache || afterWrite.TotalHits != 2 {
		t.Fatalf("write did not invalidate cache: %+v", afterWrite)
	}
}

func TestCoordinatorReportsShardFailureInsteadOfReturningPartialResults(t *testing.T) {
	service := testCoordinator(t, 1)
	service.shards = append(service.shards, unavailableShard(t))
	_, err := service.Search(context.Background(), "query", 1, 10)
	if !errors.Is(err, ErrShardUnavailable) {
		t.Fatalf("Search error = %v, want ErrShardUnavailable", err)
	}
}

func TestSearchIndexScoresAllTermsAndReturnsTotalBeforeLimit(t *testing.T) {
	index := search.NewIndex()
	index.Upsert(model.Document{ID: "matching", Title: "alpha beta"})
	index.Upsert(model.Document{ID: "alpha", Title: "alpha"})
	stats := index.QueryStats("alpha beta")
	global := search.MergeQueryStats([]search.QueryStats{stats}, "alpha beta")
	hits, total := index.Search("alpha beta", global, 1)
	if total != 2 || len(hits) != 1 || hits[0].Document.ID != "matching" {
		t.Fatalf("BM25 search = hits %v, total %d", hits, total)
	}
}

func TestCoordinatorSemanticAndHybridSearch(t *testing.T) {
	service := testCoordinator(t, 3)
	service.embedder = testEmbedder(func(text string) []float32 {
		if strings.Contains(text, "near concept") || strings.TrimSpace(text) == "feline" {
			return []float32{1, 0}
		}
		return []float32{0, 1}
	})
	for _, doc := range []model.Document{
		{ID: "semantic-match", Title: "near concept", Content: "animal family"},
		{ID: "keyword-match", Title: "feline guide", Content: "feline"},
	} {
		if err := service.Upsert(context.Background(), doc); err != nil {
			t.Fatal(err)
		}
	}

	semantic, err := service.SemanticSearch(context.Background(), "feline", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if semantic.TotalHits != 2 || len(semantic.Results) != 2 || semantic.Results[0].Document.ID != "semantic-match" {
		t.Fatalf("semantic search returned %+v", semantic)
	}
	if len(semantic.Results[0].Document.Embedding) != 0 {
		t.Fatal("semantic response exposed stored embedding vectors")
	}

	hybrid, err := service.HybridSearch(context.Background(), "feline", 1, 10, 0.3)
	if err != nil {
		t.Fatal(err)
	}
	if hybrid.CandidateCount != 2 || hybrid.KeywordTotalHits != 1 ||
		hybrid.VectorDocumentCount != 2 || len(hybrid.Results) != 2 ||
		hybrid.Results[0].Document.ID != "keyword-match" {
		t.Fatalf("hybrid search returned %+v", hybrid)
	}

	semanticWeighted, err := service.HybridSearch(context.Background(), "feline", 1, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(semanticWeighted.Results) != 2 || semanticWeighted.Results[0].Document.ID != "semantic-match" {
		t.Fatalf("semantic-weighted hybrid search returned %+v", semanticWeighted.Results)
	}
}

func TestCoordinatorSemanticSearchRequiresEmbedderAndValidVectorDimensions(t *testing.T) {
	service := testCoordinator(t, 1)
	if _, err := service.SemanticSearch(context.Background(), "query", 1, 10); !errors.Is(err, ErrSemanticDisabled) {
		t.Fatalf("SemanticSearch without embedder error=%v, want ErrSemanticDisabled", err)
	}
	service.embedder = testEmbedder(func(string) []float32 { return []float32{1, 0} })
	if err := service.Upsert(context.Background(), model.Document{ID: "doc", Title: "vector"}); err != nil {
		t.Fatal(err)
	}
	service.embedder = testEmbedder(func(string) []float32 { return []float32{1, 0, 0} })
	if _, err := service.SemanticSearch(context.Background(), "query", 1, 10); err == nil {
		t.Fatal("SemanticSearch accepted a vector dimension different from indexed documents")
	}
}
