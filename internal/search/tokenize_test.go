package search

import (
	"reflect"
	"testing"
)

func TestTokenizeHandlesUnicodeAndPunctuation(t *testing.T) {
	got := Tokenize("Go, distributed SEARCH! café 東京 42")
	want := []string{"go", "distributed", "search", "café", "東京", "42"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Tokenize() = %#v, want %#v", got, want)
	}
}

func TestNormalizeQueryDeduplicatesAndNormalizesTerms(t *testing.T) {
	if got, want := NormalizeQuery("Search search, engine!"), "search engine"; got != want {
		t.Fatalf("NormalizeQuery() = %q, want %q", got, want)
	}
}
