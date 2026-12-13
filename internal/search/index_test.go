package search

import (
	"strings"
	"testing"

	"distributed-search/internal/model"
)

func TestIndexUsesTitleBoostAndStableTieBreak(t *testing.T) {
	index := NewIndex()
	index.Upsert(model.Document{ID: "body", Content: "distributed"})
	index.Upsert(model.Document{ID: "title", Title: "distributed"})

	local := index.QueryStats("distributed")
	global := GlobalStats{
		DocumentCount:     local.DocumentCount,
		AverageDocLength:  float64(local.TotalDocLength) / float64(local.DocumentCount),
		DocumentFrequency: local.DocumentFrequency,
	}
	hits, total := index.Search("distributed", global, 1)
	if len(hits) != 1 || total != 2 {
		t.Fatalf("Search returned %d hits and %d total hits, want 1 hit and 2 total", len(hits), total)
	}
	if hits[0].Document.ID != "title" {
		t.Fatalf("title match ranked first as %q, want title", hits[0].Document.ID)
	}
	index = NewIndex()
	index.Upsert(model.Document{ID: "tie-b", Title: "distributed"})
	index.Upsert(model.Document{ID: "tie-a", Title: "distributed"})
	local = index.QueryStats("distributed")
	global = GlobalStats{
		DocumentCount:     local.DocumentCount,
		AverageDocLength:  float64(local.TotalDocLength) / float64(local.DocumentCount),
		DocumentFrequency: local.DocumentFrequency,
	}
	hits, total = index.Search("distributed", global, 10)
	if total != 2 {
		t.Fatalf("Search returned %d total hits, want 2", total)
	}
	if hits[0].Document.ID != "tie-a" || hits[1].Document.ID != "tie-b" {
		t.Fatalf("equal scores were not sorted by ID: %#v", hits)
	}
}

func TestUpsertUpdatesPostingsAndGeneration(t *testing.T) {
	index := NewIndex()
	old := model.Document{ID: "doc", Title: "oldterm"}
	if !index.Upsert(old) || index.Upsert(old) {
		t.Fatal("first upsert should change the index and identical upsert should not")
	}
	updated := model.Document{ID: "doc", Title: "newterm"}
	if !index.Upsert(updated) {
		t.Fatal("changed document should update the index")
	}

	stats := index.QueryStats("oldterm newterm")
	if stats.Generation != 2 || stats.DocumentCount != 1 {
		t.Fatalf("unexpected index stats: %+v", stats)
	}
	if stats.DocumentFrequency["oldterm"] != 0 || stats.DocumentFrequency["newterm"] != 1 {
		t.Fatalf("old postings were not removed on upsert: %+v", stats.DocumentFrequency)
	}
}

func TestMergeQueryStatsBuildsCorpusWideBM25Statistics(t *testing.T) {
	query := "alpha beta"
	global := MergeQueryStats([]QueryStats{
		{DocumentCount: 2, TotalDocLength: 8, DocumentFrequency: map[string]int{"alpha": 1}},
		{DocumentCount: 3, TotalDocLength: 12, DocumentFrequency: map[string]int{"alpha": 2, "beta": 1}},
	}, query)
	if global.DocumentCount != 5 || global.AverageDocLength != 4 {
		t.Fatalf("unexpected corpus totals: %+v", global)
	}
	if global.DocumentFrequency["alpha"] != 3 || global.DocumentFrequency["beta"] != 1 {
		t.Fatalf("unexpected global document frequencies: %+v", global.DocumentFrequency)
	}
}

func TestSearchReturnsBoundedUnicodeSafeContentSnippet(t *testing.T) {
	index := NewIndex()
	content := strings.Repeat("界", 400)
	index.Upsert(model.Document{ID: "doc", Title: "term", Content: content})
	stats := index.QueryStats("term")
	global := MergeQueryStats([]QueryStats{stats}, "term")
	hits, _ := index.Search("term", global, 1)
	if got := []rune(hits[0].Document.Content); len(got) != 323 || string(got[len(got)-3:]) != "..." {
		t.Fatalf("snippet rune count = %d, suffix=%q", len(got), string(got[len(got)-3:]))
	}
}
