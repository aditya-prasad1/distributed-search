package model

import "testing"

func TestNormalizeDocumentUsesCanonicalURLAsStableIdentity(t *testing.T) {
	first, err := NormalizeDocument(Document{
		URL:     "https://Example.com/page#section-one",
		Title:   "  Example page  ",
		Content: "  searchable text  ",
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := NormalizeDocument(Document{
		URL:     "https://example.com/page#section-two",
		Title:   "Example page",
		Content: "searchable text",
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.URL != "https://example.com/page" || first.ID != second.ID {
		t.Fatalf("canonical URL identity mismatch: first=%+v second=%+v", first, second)
	}
	if first.Title != "Example page" || first.Content != "searchable text" {
		t.Fatalf("document fields were not trimmed: %+v", first)
	}
}

func TestNormalizeDocumentRejectsUnsupportedSchemesAndEmptyContent(t *testing.T) {
	tests := []Document{
		{URL: "file:///etc/passwd", Title: "file"},
		{ID: "empty", URL: "https://example.test/"},
		{ID: "credentials", URL: "https://user:pass@example.test/", Content: "text"},
	}
	for _, doc := range tests {
		if _, err := NormalizeDocument(doc); err == nil {
			t.Errorf("NormalizeDocument(%+v) succeeded; want an error", doc)
		}
	}
}
