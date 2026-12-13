package coordinator

import (
	"container/list"
	"sync"
	"time"

	"distributed-search/internal/search"
)

type cacheEntry struct {
	key       string
	value     SearchResponse
	expiresAt time.Time
	version   uint64
}

type queryCache struct {
	mu        sync.Mutex
	capacity  int
	ttl       time.Duration
	entries   map[string]*list.Element
	order     *list.List
	hits      uint64
	misses    uint64
	evictions uint64
}

func newQueryCache(capacity int, ttl time.Duration) *queryCache {
	if capacity < 1 {
		capacity = 1
	}
	if ttl <= 0 {
		ttl = time.Minute
	}
	return &queryCache{
		capacity: capacity,
		ttl:      ttl,
		entries:  make(map[string]*list.Element),
		order:    list.New(),
	}
}

func (c *queryCache) Get(key string, version uint64) (SearchResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element := c.entries[key]
	if element == nil {
		c.misses++
		return SearchResponse{}, false
	}
	entry := element.Value.(*cacheEntry)
	if time.Now().After(entry.expiresAt) || entry.version != version {
		delete(c.entries, key)
		c.order.Remove(element)
		c.misses++
		return SearchResponse{}, false
	}
	c.order.MoveToFront(element)
	c.hits++
	return cloneSearchResponse(entry.value), true
}

func (c *queryCache) Set(key string, value SearchResponse, version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element := c.entries[key]; element != nil {
		entry := element.Value.(*cacheEntry)
		entry.value = cloneSearchResponse(value)
		entry.expiresAt = time.Now().Add(c.ttl)
		entry.version = version
		c.order.MoveToFront(element)
		return
	}
	element := c.order.PushFront(&cacheEntry{
		key: key, value: cloneSearchResponse(value), expiresAt: time.Now().Add(c.ttl), version: version,
	})
	c.entries[key] = element
	if c.order.Len() > c.capacity {
		oldest := c.order.Back()
		delete(c.entries, oldest.Value.(*cacheEntry).key)
		c.order.Remove(oldest)
		c.evictions++
	}
}

func cloneSearchResponse(response SearchResponse) SearchResponse {
	response.Results = append([]search.Hit(nil), response.Results...)
	return response
}

func (c *queryCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*list.Element)
	c.order.Init()
}

func (c *queryCache) Counts() (uint64, uint64, uint64, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.evictions, len(c.entries)
}
