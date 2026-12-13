package shard

import (
	"os"
	"path/filepath"
	"testing"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

func TestStorePersistsDocumentsAndSkipsIdenticalUpserts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shard", "documents.jsonl")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	doc := model.Document{URL: "https://example.test/a#part", Title: "Search", Content: "distributed engine"}
	changed, err := store.Upsert(doc)
	if err != nil || !changed {
		t.Fatalf("first Upsert() = (%v, %v), want (true, nil)", changed, err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	changed, err = store.Upsert(model.Document{URL: "https://example.test/a", Title: "Search", Content: "distributed engine"})
	if err != nil || changed {
		t.Fatalf("identical Upsert() = (%v, %v), want (false, nil)", changed, err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if before.Size() != after.Size() {
		t.Fatalf("identical upsert grew log from %d to %d bytes", before.Size(), after.Size())
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stats := store.QueryStats("distributed")
	if stats.DocumentCount != 1 || stats.DocumentFrequency["distributed"] != 1 {
		t.Fatalf("document was not restored from log: %+v", stats)
	}
	global := search.MergeQueryStats([]search.QueryStats{stats}, "distributed")
	hits, _, err := store.Search("distributed", global, stats.Generation, 10)
	if err != nil || len(hits) != 1 || hits[0].Document.Title != "Search" {
		t.Fatalf("restored document could not be searched: hits=%+v err=%v", hits, err)
	}
}

func TestStoreTruncatesIncompleteFinalRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "documents.jsonl")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Upsert(model.Document{ID: "one", Title: "valid"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(`{"id":"partial"`); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if got := store.Stats().DocumentCount; got != 1 {
		t.Fatalf("replayed document count = %d, want 1", got)
	}
	if _, err := store.Upsert(model.Document{ID: "two", Title: "next"}); err != nil {
		t.Fatalf("append after recovering partial record: %v", err)
	}
}

func TestStoreRejectsMalformedCompleteLogRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "documents.jsonl")
	if err := os.WriteFile(path, []byte("{broken}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(path); err == nil {
		t.Fatal("OpenStore succeeded with malformed complete record")
	}
}

func TestStorePersistsEmbeddingsAndEnforcesShardDimensions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vectors.jsonl")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Upsert(model.Document{ID: "vector-a", Title: "related", Embedding: []float32{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Upsert(model.Document{ID: "vector-b", Title: "other", Embedding: []float32{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Upsert(model.Document{ID: "bad-dimension", Title: "bad", Embedding: []float32{0, 0, 1}}); err == nil {
		t.Fatal("store accepted a vector with inconsistent dimensions")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stats := store.VectorStats()
	if stats.DocumentCount != 2 || stats.Dimensions != 2 {
		t.Fatalf("unexpected vector stats after replay: %+v", stats)
	}
	hits, total, err := store.SemanticSearch([]float32{1, 0}, stats.Generation, 10)
	if err != nil || total != 2 || len(hits) != 2 || hits[0].Document.ID != "vector-a" {
		t.Fatalf("restored semantic search returned hits=%+v total=%d err=%v", hits, total, err)
	}
}
