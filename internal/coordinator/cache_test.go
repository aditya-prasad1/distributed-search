package coordinator

import (
	"testing"
	"time"
)

func TestQueryCacheEnforcesVersionExpiryAndLRUEviction(t *testing.T) {
	cache := newQueryCache(1, 15*time.Millisecond)
	cache.Set("first", SearchResponse{Query: "first"}, 1)
	if _, ok := cache.Get("first", 2); ok {
		t.Fatal("cache returned an entry for a stale index version")
	}
	cache.Set("first", SearchResponse{Query: "first"}, 2)
	if _, ok := cache.Get("first", 2); !ok {
		t.Fatal("cache missed a current entry")
	}
	cache.Set("second", SearchResponse{Query: "second"}, 2)
	if _, ok := cache.Get("first", 2); ok {
		t.Fatal("cache did not evict least-recently-used entry")
	}
	if _, ok := cache.Get("second", 2); !ok {
		t.Fatal("cache evicted its most-recently-used entry")
	}
	time.Sleep(20 * time.Millisecond)
	if _, ok := cache.Get("second", 2); ok {
		t.Fatal("cache returned an expired entry")
	}
}
