package crawl_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"distributed-search/internal/coordinator"
	"distributed-search/internal/crawl"
	"distributed-search/internal/model"
	"distributed-search/internal/search"
	"distributed-search/internal/shard"
	"net/http/httptest"
)

type fixedFetcher struct {
	page crawl.Page
	err  error
}

func (f fixedFetcher) Fetch(context.Context, string) (crawl.Page, error) {
	return f.page, f.err
}

func TestWorkerClaimsFetchesIndexesAndCompletesTask(t *testing.T) {
	store, err := shard.OpenStore(filepath.Join(t.TempDir(), "shard.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	shardServer := httptest.NewServer(shard.NewHandler(store))
	defer shardServer.Close()
	shardClient, err := coordinator.NewShard(shardServer.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	service, err := coordinator.New(coordinator.Config{
		Shards:         []coordinator.Shard{shardClient},
		CrawlQueuePath: filepath.Join(t.TempDir(), "crawl.jsonl"),
		CrawlMaxDepth:  1,
		WorkerToken:    "test-worker-token-32bytes-long",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	server := httptest.NewServer(coordinator.NewHandler(service))
	defer server.Close()

	if _, err := service.EnqueueURLs([]string{"https://example.test/"}, 0); err != nil {
		t.Fatal(err)
	}
	worker, err := crawl.NewWorker(crawl.WorkerConfig{
		CoordinatorURL: server.URL, Token: "test-worker-token-32bytes-long",
	}, fixedFetcher{page: crawl.Page{
		URL: "https://example.test/", Title: "Example Search", Content: "Distributed engine",
		Links: []string{"https://example.test/next"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	worked, err := worker.RunOnce(context.Background())
	if err != nil || !worked {
		t.Fatalf("RunOnce() = (%v, %v), want (true, nil)", worked, err)
	}
	stats := service.CrawlStats()
	if stats.Completed != 1 || stats.Queued != 1 {
		t.Fatalf("unexpected crawl queue stats: %+v", stats)
	}
	queryStats := store.QueryStats("distributed")
	global := search.MergeQueryStats([]search.QueryStats{queryStats}, "distributed")
	hits, _, err := store.Search("distributed", global, queryStats.Generation, 10)
	if err != nil || len(hits) != 1 || hits[0].Document.Title != "Example Search" {
		t.Fatalf("crawled document missing from shard: hits=%+v err=%v", hits, err)
	}
}

func TestWorkerRejectsMissingToken(t *testing.T) {
	if _, err := crawl.NewWorker(crawl.WorkerConfig{CoordinatorURL: "http://localhost:8080"}, fixedFetcher{}); err == nil {
		t.Fatal("NewWorker accepted an empty token")
	}
}

func TestCrawlDocumentNormalizationUsesCanonicalPageURL(t *testing.T) {
	doc, err := model.NormalizeDocument(model.Document{URL: "https://Example.test/page#top", Title: "Page"})
	if err != nil {
		t.Fatal(err)
	}
	if doc.URL != "https://example.test/page" {
		t.Fatalf("canonical URL = %q", doc.URL)
	}
}
