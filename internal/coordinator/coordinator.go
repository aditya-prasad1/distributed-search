package coordinator

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

var ErrShardUnavailable = errors.New("one or more shards are unavailable")

type Config struct {
	Shards       []Shard
	CacheEntries int
	CacheTTL     time.Duration
	RequestLimit time.Duration
}

type Coordinator struct {
	shards       []Shard
	cache        *queryCache
	requestLimit time.Duration
	searches     atomic.Uint64
	writes       atomic.Uint64
	flightMu     sync.Mutex
	flights      map[string]*searchFlight
}

type searchFlight struct {
	done     chan struct{}
	response SearchResponse
	err      error
}

type SearchResponse struct {
	Query     string        `json:"query"`
	TotalHits int           `json:"total_hits"`
	Page      int           `json:"page"`
	Size      int           `json:"size"`
	Results   []search.Hit  `json:"results"`
	Took      time.Duration `json:"took"`
	Cache     bool          `json:"cache"`
}

func New(config Config) (*Coordinator, error) {
	if len(config.Shards) == 0 {
		return nil, errors.New("at least one shard must be configured")
	}
	if config.RequestLimit <= 0 {
		config.RequestLimit = 5 * time.Second
	}
	return &Coordinator{
		shards:       append([]Shard(nil), config.Shards...),
		cache:        newQueryCache(config.CacheEntries, config.CacheTTL),
		requestLimit: config.RequestLimit,
		flights:      make(map[string]*searchFlight),
	}, nil
}

func (c *Coordinator) Search(ctx context.Context, query string, page, size int) (SearchResponse, error) {
	query = search.NormalizeQuery(query)
	if query == "" {
		return SearchResponse{}, errors.New("query must contain at least one searchable term")
	}
	if len(query) > 1024 {
		return SearchResponse{}, errors.New("query exceeds 1024 bytes")
	}
	if page < 1 || page > 10000 || size < 1 || size > 100 {
		return SearchResponse{}, errors.New("page must be 1..10000 and size must be 1..100")
	}
	key := query + "\x00" + strconv.Itoa(page) + "\x00" + strconv.Itoa(size)
	if response, ok := c.cache.Get(key); ok {
		response.Cache = true
		return response, nil
	}
	c.flightMu.Lock()
	if flight := c.flights[key]; flight != nil {
		c.flightMu.Unlock()
		select {
		case <-flight.done:
			if flight.err != nil {
				return SearchResponse{}, flight.err
			}
			flight.response.Cache = true
			return flight.response, nil
		case <-ctx.Done():
			return SearchResponse{}, ctx.Err()
		}
	}
	flight := &searchFlight{done: make(chan struct{})}
	c.flights[key] = flight
	c.flightMu.Unlock()

	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	var response SearchResponse
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		response, err = c.searchOnce(ctx, query, page, size)
		if !errors.Is(err, ErrStaleShard) {
			break
		}
	}
	if err != nil {
		c.flightMu.Lock()
		flight.err = err
		delete(c.flights, key)
		close(flight.done)
		c.flightMu.Unlock()
		return SearchResponse{}, err
	}
	response.Took = time.Since(start)
	c.searches.Add(1)
	c.cache.Set(key, response)
	c.flightMu.Lock()
	flight.response = response
	delete(c.flights, key)
	close(flight.done)
	c.flightMu.Unlock()
	return response, nil
}

var ErrStaleShard = errors.New("a shard index changed during search")

func (c *Coordinator) searchOnce(ctx context.Context, query string, page, size int) (SearchResponse, error) {
	stats, err := parallelMap(c.shards, func(shard Shard) (search.QueryStats, error) {
		return shard.QueryStats(ctx, query)
	})
	if err != nil {
		return SearchResponse{}, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	global := search.MergeQueryStats(stats, query)
	limit := page * size
	responses, err := parallelMapIndexed(c.shards, func(index int, shard Shard) (shardSearchResponse, error) {
		return shard.Search(ctx, query, global, stats[index].Generation, limit)
	})
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
			return SearchResponse{}, fmt.Errorf("%w: %v", ErrStaleShard, err)
		}
		return SearchResponse{}, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}

	allHits := make([]search.Hit, 0)
	totalHits := 0
	for _, response := range responses {
		allHits = append(allHits, response.Hits...)
		totalHits += response.TotalHits
	}
	sort.Slice(allHits, func(a, b int) bool {
		if allHits[a].Score == allHits[b].Score {
			return allHits[a].Document.ID < allHits[b].Document.ID
		}
		return allHits[a].Score > allHits[b].Score
	})
	offset := (page - 1) * size
	if offset > len(allHits) {
		offset = len(allHits)
	}
	end := offset + size
	if end > len(allHits) {
		end = len(allHits)
	}
	return SearchResponse{
		Query: query, TotalHits: totalHits, Page: page, Size: size,
		Results: append([]search.Hit{}, allHits[offset:end]...),
	}, nil
}

func parallelMap[T any, R any](items []T, operation func(T) (R, error)) ([]R, error) {
	return parallelMapIndexed(items, func(_ int, item T) (R, error) { return operation(item) })
}

func parallelMapIndexed[T any, R any](items []T, operation func(int, T) (R, error)) ([]R, error) {
	type outcome struct {
		index int
		value R
		err   error
	}
	results := make([]R, len(items))
	outcomes := make(chan outcome, len(items))
	var wait sync.WaitGroup
	for index, item := range items {
		wait.Add(1)
		go func(index int, item T) {
			defer wait.Done()
			value, err := operation(index, item)
			outcomes <- outcome{index: index, value: value, err: err}
		}(index, item)
	}
	wait.Wait()
	close(outcomes)
	var failures []string
	for result := range outcomes {
		results[result.index] = result.value
		if result.err != nil {
			failures = append(failures, result.err.Error())
		}
	}
	if len(failures) > 0 {
		sort.Strings(failures)
		return nil, errors.New(strings.Join(failures, "; "))
	}
	return results, nil
}

func (c *Coordinator) Upsert(ctx context.Context, input model.Document) error {
	doc, err := model.NormalizeDocument(input)
	if err != nil {
		return err
	}
	shardIndex := c.shardFor(doc.ID)
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	if err := c.shards[shardIndex].Upsert(ctx, doc); err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	c.writes.Add(1)
	c.cache.Clear()
	return nil
}

func (c *Coordinator) shardFor(id string) int {
	sum := sha256.Sum256([]byte(id))
	return int(uint64(sum[0])<<24|uint64(sum[1])<<16|uint64(sum[2])<<8|uint64(sum[3])) % len(c.shards)
}

type ShardStatus struct {
	URL    string `json:"url"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (c *Coordinator) ShardStatuses(ctx context.Context) []ShardStatus {
	statuses, _ := parallelMap(c.shards, func(shard Shard) (ShardStatus, error) {
		ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
		defer cancel()
		if err := shard.Health(ctx); err != nil {
			return ShardStatus{URL: shard.URL, Status: "unavailable", Error: err.Error()}, nil
		}
		return ShardStatus{URL: shard.URL, Status: "ok"}, nil
	})
	return statuses
}

type AggregateStats struct {
	ShardCount    int       `json:"shard_count"`
	HealthyShards int       `json:"healthy_shards"`
	DocumentCount int       `json:"document_count"`
	Searches      uint64    `json:"searches"`
	Writes        uint64    `json:"writes"`
	CacheHits     uint64    `json:"cache_hits"`
	CacheMisses   uint64    `json:"cache_misses"`
	CacheEntries  int       `json:"cache_entries"`
	Timestamp     time.Time `json:"timestamp"`
}

func (c *Coordinator) Stats(ctx context.Context) (AggregateStats, error) {
	shards, err := parallelMap(c.shards, func(shard Shard) (search.QueryStats, error) {
		ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
		defer cancel()
		return shard.Stats(ctx)
	})
	if err != nil {
		return AggregateStats{}, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	var documents int
	for _, shard := range shards {
		documents += shard.DocumentCount
	}
	hits, misses, entries := c.cache.Counts()
	healthy := len(c.ShardStatuses(ctx))
	return AggregateStats{
		ShardCount: len(c.shards), HealthyShards: healthy, DocumentCount: documents,
		Searches: c.searches.Load(), Writes: c.writes.Load(),
		CacheHits: hits, CacheMisses: misses, CacheEntries: entries,
		Timestamp: time.Now().UTC(),
	}, nil
}

func (c *Coordinator) Health(ctx context.Context) (int, []ShardStatus) {
	statuses := c.ShardStatuses(ctx)
	healthy := 0
	for _, status := range statuses {
		if status.Status == "ok" {
			healthy++
		}
	}
	if healthy == len(statuses) {
		return http.StatusOK, statuses
	}
	return http.StatusServiceUnavailable, statuses
}
