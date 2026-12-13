package coordinator

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"distributed-search/internal/crawl"
	"distributed-search/internal/embedding"
	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

var (
	ErrShardUnavailable     = errors.New("one or more shards are unavailable")
	ErrCrawlDisabled        = errors.New("crawler API is not enabled")
	ErrSemanticDisabled     = errors.New("semantic text search is not configured; configure Ollama or submit an explicit vector")
	ErrEmbeddingUnavailable = errors.New("embedding service is unavailable")
)

const (
	maxSearchPage    = 1000
	maxSearchSize    = 100
	maxSearchResults = 1000
)

type Config struct {
	Shards           []Shard
	CacheEntries     int
	CacheTTL         time.Duration
	RequestLimit     time.Duration
	CrawlQueuePath   string
	CrawlMaxTasks    int
	CrawlMaxAttempts int
	CrawlLeaseTime   time.Duration
	CrawlMaxDepth    int
	WorkerToken      string
	Embedder         embedding.Embedder
}

type Coordinator struct {
	shards             []Shard
	cache              *queryCache
	requestLimit       time.Duration
	queue              *crawl.Queue
	maxCrawlDepth      int
	workerToken        string
	embedder           embedding.Embedder
	searches           atomic.Uint64
	writes             atomic.Uint64
	cacheVersion       atomic.Uint64
	cacheInvalidations atomic.Uint64
	flightMu           sync.Mutex
	flights            map[string]*searchFlight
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

type HybridHit struct {
	Document      model.Document `json:"document"`
	KeywordScore  float64        `json:"keyword_score"`
	SemanticScore float64        `json:"semantic_score"`
	HybridScore   float64        `json:"hybrid_score"`
}

type HybridResponse struct {
	Query               string        `json:"query"`
	Page                int           `json:"page"`
	Size                int           `json:"size"`
	CandidateCount      int           `json:"candidate_count"`
	KeywordTotalHits    int           `json:"keyword_total_hits"`
	VectorDocumentCount int           `json:"vector_document_count"`
	KeywordWeight       float64       `json:"keyword_weight"`
	Results             []HybridHit   `json:"results"`
	Took                time.Duration `json:"took"`
}

func New(config Config) (*Coordinator, error) {
	if len(config.Shards) == 0 {
		return nil, errors.New("at least one shard must be configured")
	}
	if config.WorkerToken != "" {
		if len(config.WorkerToken) < 16 || len(config.WorkerToken) > 256 {
			return nil, errors.New("crawler worker token must be between 16 and 256 bytes")
		}
		for _, character := range config.WorkerToken {
			if character < 0x21 || character > 0x7e {
				return nil, errors.New("crawler worker token must contain visible ASCII characters only")
			}
		}
	}
	if config.RequestLimit <= 0 {
		config.RequestLimit = 5 * time.Second
	}
	service := &Coordinator{
		shards:        append([]Shard(nil), config.Shards...),
		cache:         newQueryCache(config.CacheEntries, config.CacheTTL),
		requestLimit:  config.RequestLimit,
		flights:       make(map[string]*searchFlight),
		maxCrawlDepth: config.CrawlMaxDepth,
		workerToken:   config.WorkerToken,
		embedder:      config.Embedder,
	}
	if service.maxCrawlDepth < 0 || service.maxCrawlDepth > 100 {
		return nil, errors.New("crawl maximum depth must be between 0 and 100")
	}
	if config.CrawlQueuePath != "" {
		queue, err := crawl.OpenQueue(crawl.QueueConfig{
			Path: config.CrawlQueuePath, MaxTasks: config.CrawlMaxTasks,
			MaxAttempts: config.CrawlMaxAttempts, LeaseTime: config.CrawlLeaseTime,
		})
		if err != nil {
			return nil, err
		}
		service.queue = queue
	}
	return service, nil
}

func (c *Coordinator) Search(ctx context.Context, query string, page, size int) (SearchResponse, error) {
	query = search.NormalizeQuery(query)
	if err := validateSearchWindow(query, page, size); err != nil {
		return SearchResponse{}, err
	}
	key := query + "\x00" + strconv.Itoa(page) + "\x00" + strconv.Itoa(size)
	started := time.Now()
	cacheVersion := c.cacheVersion.Load()
	c.searches.Add(1)
	if response, ok := c.cache.Get(key, cacheVersion); ok {
		response.Cache = true
		response.Took = time.Since(started)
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
			flight.response.Took = time.Since(started)
			return flight.response, nil
		case <-ctx.Done():
			return SearchResponse{}, ctx.Err()
		}
	}
	flight := &searchFlight{done: make(chan struct{})}
	c.flights[key] = flight
	c.flightMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	hits, total, err := c.searchCandidates(ctx, query, page*size)
	if err != nil {
		c.flightMu.Lock()
		flight.err = err
		delete(c.flights, key)
		close(flight.done)
		c.flightMu.Unlock()
		return SearchResponse{}, err
	}
	start, end := searchWindow(page, size, len(hits))
	response := SearchResponse{
		Query: query, TotalHits: total, Page: page, Size: size,
		Results: append([]search.Hit{}, hits[start:end]...),
	}
	response.Took = time.Since(started)
	if c.cacheVersion.Load() == cacheVersion {
		c.cache.Set(key, response, cacheVersion)
	}
	c.flightMu.Lock()
	flight.response = response
	delete(c.flights, key)
	close(flight.done)
	c.flightMu.Unlock()
	return response, nil
}

var ErrStaleShard = errors.New("a shard index changed during search")

func validateSearchWindow(query string, page, size int) error {
	if strings.TrimSpace(query) == "" {
		return errors.New("query must contain at least one searchable term")
	}
	if len(query) > 1024 {
		return errors.New("query exceeds 1024 bytes")
	}
	if page < 1 || page > maxSearchPage || size < 1 || size > maxSearchSize || page*size > maxSearchResults {
		return errors.New("page must be 1..1000, size 1..100, and page times size at most 1000")
	}
	return nil
}

func searchWindow(page, size, available int) (int, int) {
	start := (page - 1) * size
	if start > available {
		start = available
	}
	end := start + size
	if end > available {
		end = available
	}
	return start, end
}

func (c *Coordinator) searchCandidates(ctx context.Context, query string, limit int) ([]search.Hit, int, error) {
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	var hits []search.Hit
	var total int
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		hits, total, err = c.searchOnce(ctx, query, limit)
		if !errors.Is(err, ErrStaleShard) {
			break
		}
	}
	return hits, total, err
}

func (c *Coordinator) searchOnce(ctx context.Context, query string, limit int) ([]search.Hit, int, error) {
	stats, err := parallelMap(c.shards, func(shard Shard) (search.QueryStats, error) {
		return shard.QueryStats(ctx, query)
	})
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	global := search.MergeQueryStats(stats, query)
	responses, err := parallelMapIndexed(c.shards, func(index int, shard Shard) (shardSearchResponse, error) {
		return shard.Search(ctx, query, global, stats[index].Generation, limit)
	})
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
			return nil, 0, fmt.Errorf("%w: %v", ErrStaleShard, err)
		}
		return nil, 0, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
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
	return allHits, totalHits, nil
}

func (c *Coordinator) SemanticSearch(ctx context.Context, query string, page, size int) (SearchResponse, error) {
	query = strings.TrimSpace(query)
	if err := validateSearchWindow(query, page, size); err != nil {
		return SearchResponse{}, err
	}
	if c.embedder == nil {
		return SearchResponse{}, ErrSemanticDisabled
	}
	key := "semantic\x00" + query + "\x00" + strconv.Itoa(page) + "\x00" + strconv.Itoa(size)
	cacheVersion := c.cacheVersion.Load()
	if response, ok := c.cache.Get(key, cacheVersion); ok {
		response.Cache = true
		return response, nil
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	vector, err := c.embedder.Embed(ctx, query)
	if err != nil {
		return SearchResponse{}, fmt.Errorf("%w: %v", ErrEmbeddingUnavailable, err)
	}
	hits, total, err := c.vectorCandidates(ctx, vector, page*size)
	if err != nil {
		return SearchResponse{}, err
	}
	start, end := searchWindow(page, size, len(hits))
	response := SearchResponse{
		Query: query, TotalHits: total, Page: page, Size: size,
		Results: append([]search.Hit{}, hits[start:end]...),
		Took:    time.Since(started),
	}
	if c.cacheVersion.Load() == cacheVersion {
		c.cache.Set(key, response, cacheVersion)
	}
	return response, nil
}

func (c *Coordinator) VectorSearch(ctx context.Context, vector []float32, page, size int) (SearchResponse, error) {
	if err := validateSearchWindow("vector", page, size); err != nil {
		return SearchResponse{}, err
	}
	if err := model.ValidateEmbedding(vector); err != nil {
		return SearchResponse{}, err
	}
	started := time.Now()
	hits, total, err := c.vectorCandidates(ctx, vector, page*size)
	if err != nil {
		return SearchResponse{}, err
	}
	start, end := searchWindow(page, size, len(hits))
	return SearchResponse{
		Query: "vector", TotalHits: total, Page: page, Size: size,
		Results: append([]search.Hit{}, hits[start:end]...),
		Took:    time.Since(started),
	}, nil
}

func (c *Coordinator) vectorCandidates(ctx context.Context, vector []float32, limit int) ([]search.Hit, int, error) {
	if err := model.ValidateEmbedding(vector); err != nil {
		return nil, 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	var hits []search.Hit
	var total int
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		hits, total, err = c.vectorSearchOnce(ctx, vector, limit)
		if !errors.Is(err, ErrStaleShard) {
			break
		}
	}
	return hits, total, err
}

func (c *Coordinator) vectorSearchOnce(ctx context.Context, vector []float32, limit int) ([]search.Hit, int, error) {
	stats, err := parallelMap(c.shards, func(shard Shard) (search.VectorStats, error) {
		return shard.VectorStats(ctx)
	})
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	vectorDocuments := 0
	for _, stat := range stats {
		if stat.Dimensions < 0 {
			return nil, 0, errors.New("a shard contains inconsistent embedding dimensions")
		}
		if stat.DocumentCount == 0 {
			continue
		}
		if stat.Dimensions != len(vector) {
			return nil, 0, fmt.Errorf("query vector has %d dimensions, shard has %d", len(vector), stat.Dimensions)
		}
		vectorDocuments += stat.DocumentCount
	}
	responses, err := parallelMapIndexed(c.shards, func(index int, shard Shard) (shardSearchResponse, error) {
		return shard.SemanticSearch(ctx, vector, stats[index].Generation, limit)
	})
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
			return nil, 0, fmt.Errorf("%w: %v", ErrStaleShard, err)
		}
		return nil, 0, fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	allHits := make([]search.Hit, 0)
	totalHits := 0
	for _, response := range responses {
		allHits = append(allHits, response.Hits...)
		totalHits += response.TotalHits
	}
	if totalHits != vectorDocuments {
		return nil, 0, fmt.Errorf("%w: vector document counts changed during search", ErrStaleShard)
	}
	sort.Slice(allHits, func(a, b int) bool {
		if allHits[a].Score == allHits[b].Score {
			return allHits[a].Document.ID < allHits[b].Document.ID
		}
		return allHits[a].Score > allHits[b].Score
	})
	return allHits, totalHits, nil
}

func (c *Coordinator) HybridSearch(ctx context.Context, query string, page, size int, keywordWeight float64) (HybridResponse, error) {
	query = strings.TrimSpace(query)
	keywordQuery := search.NormalizeQuery(query)
	if err := validateSearchWindow(keywordQuery, page, size); err != nil {
		return HybridResponse{}, err
	}
	if c.embedder == nil {
		return HybridResponse{}, ErrSemanticDisabled
	}
	if math.IsNaN(keywordWeight) || math.IsInf(keywordWeight, 0) || keywordWeight < 0 || keywordWeight > 1 {
		return HybridResponse{}, errors.New("keyword weight must be between 0 and 1")
	}
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	vector, err := c.embedder.Embed(ctx, query)
	if err != nil {
		return HybridResponse{}, fmt.Errorf("%w: %v", ErrEmbeddingUnavailable, err)
	}

	type candidateResult struct {
		keywordHits  []search.Hit
		keywordTotal int
		vectorHits   []search.Hit
		vectorTotal  int
		err          error
	}
	keywordResults := make(chan candidateResult, 1)
	go func() {
		hits, total, err := c.searchCandidates(ctx, keywordQuery, page*size)
		keywordResults <- candidateResult{keywordHits: hits, keywordTotal: total, err: err}
	}()
	vectorResults := make(chan candidateResult, 1)
	go func() {
		hits, total, err := c.vectorCandidates(ctx, vector, page*size)
		vectorResults <- candidateResult{vectorHits: hits, vectorTotal: total, err: err}
	}()
	keywordResult, vectorResult := <-keywordResults, <-vectorResults
	if keywordResult.err != nil {
		return HybridResponse{}, keywordResult.err
	}
	if vectorResult.err != nil {
		return HybridResponse{}, vectorResult.err
	}

	type fusedResult struct {
		hit          HybridHit
		keywordRank  int
		semanticRank int
	}
	byID := make(map[string]*fusedResult, len(keywordResult.keywordHits)+len(vectorResult.vectorHits))
	for rank, hit := range keywordResult.keywordHits {
		result := &fusedResult{
			hit:         HybridHit{Document: hit.Document, KeywordScore: hit.Score},
			keywordRank: rank + 1,
		}
		byID[hit.Document.ID] = result
	}
	for rank, hit := range vectorResult.vectorHits {
		result := byID[hit.Document.ID]
		if result == nil {
			result = &fusedResult{hit: HybridHit{Document: hit.Document}}
			byID[hit.Document.ID] = result
		}
		result.hit.SemanticScore = hit.Score
		result.semanticRank = rank + 1
	}
	fused := make([]HybridHit, 0, len(byID))
	for _, result := range byID {
		if result.keywordRank > 0 {
			result.hit.HybridScore += keywordWeight / float64(60+result.keywordRank)
		}
		if result.semanticRank > 0 {
			result.hit.HybridScore += (1 - keywordWeight) / float64(60+result.semanticRank)
		}
		fused = append(fused, result.hit)
	}
	sort.Slice(fused, func(a, b int) bool {
		if fused[a].HybridScore == fused[b].HybridScore {
			return fused[a].Document.ID < fused[b].Document.ID
		}
		return fused[a].HybridScore > fused[b].HybridScore
	})
	start, end := searchWindow(page, size, len(fused))
	return HybridResponse{
		Query: query, Page: page, Size: size,
		CandidateCount: len(fused), KeywordTotalHits: keywordResult.keywordTotal,
		VectorDocumentCount: vectorResult.vectorTotal, KeywordWeight: keywordWeight,
		Results: append([]HybridHit{}, fused[start:end]...),
		Took:    time.Since(started),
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
	if len(doc.Embedding) == 0 && c.embedder != nil {
		text := strings.TrimSpace(strings.Join([]string{doc.Title, doc.Content}, "\n"))
		if text == "" {
			return errors.New("document needs title or content to generate an embedding")
		}
		ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
		doc.Embedding, err = c.embedder.Embed(ctx, text)
		cancel()
		if err != nil {
			return fmt.Errorf("%w: embed document: %v", ErrEmbeddingUnavailable, err)
		}
		doc, err = model.NormalizeDocument(doc)
		if err != nil {
			return err
		}
	}
	shardIndex := c.shardFor(doc.ID)
	ctx, cancel := context.WithTimeout(ctx, c.requestLimit)
	defer cancel()
	if err := c.shards[shardIndex].Upsert(ctx, doc); err != nil {
		return fmt.Errorf("%w: %v", ErrShardUnavailable, err)
	}
	c.writes.Add(1)
	c.cacheVersion.Add(1)
	c.cacheInvalidations.Add(1)
	c.cache.Clear()
	return nil
}

func (c *Coordinator) shardFor(id string) int {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(id))
	return int(hash.Sum64() % uint64(len(c.shards)))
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
	ShardCount         int              `json:"shard_count"`
	HealthyShards      int              `json:"healthy_shards"`
	DocumentCount      int              `json:"document_count"`
	Searches           uint64           `json:"searches"`
	Writes             uint64           `json:"writes"`
	CacheHits          uint64           `json:"cache_hits"`
	CacheMisses        uint64           `json:"cache_misses"`
	CacheEvictions     uint64           `json:"cache_evictions"`
	CacheInvalidations uint64           `json:"cache_invalidations"`
	CacheEntries       int              `json:"cache_entries"`
	Timestamp          time.Time        `json:"timestamp"`
	Crawl              crawl.QueueStats `json:"crawl"`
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
	for _, shardStats := range shards {
		documents += shardStats.DocumentCount
	}
	hits, misses, evictions, entries := c.cache.Counts()
	healthy := len(c.ShardStatuses(ctx))
	return AggregateStats{
		ShardCount: len(c.shards), HealthyShards: healthy, DocumentCount: documents,
		Searches: c.searches.Load(), Writes: c.writes.Load(),
		CacheHits: hits, CacheMisses: misses, CacheEvictions: evictions,
		CacheInvalidations: c.cacheInvalidations.Load(), CacheEntries: entries,
		Timestamp: time.Now().UTC(), Crawl: c.CrawlStats(),
	}, nil
}

func (c *Coordinator) EnqueueURLs(urls []string, depth int) (int, error) {
	if c.queue == nil || c.workerToken == "" {
		return 0, ErrCrawlDisabled
	}
	if depth > c.maxCrawlDepth {
		return 0, errors.New("crawl depth exceeds configured maximum")
	}
	return c.queue.Enqueue(urls, depth)
}

func (c *Coordinator) ClaimCrawlTask(now time.Time) (*crawl.Task, error) {
	if c.queue == nil || c.workerToken == "" {
		return nil, ErrCrawlDisabled
	}
	return c.queue.Claim(now)
}

type CrawlReport struct {
	URL         string
	DocumentURL string
	LeaseToken  string
	Title       string
	Content     string
	Links       []string
	Error       string
	Permanent   bool
}

func (c *Coordinator) CompleteCrawlTask(ctx context.Context, report CrawlReport, now time.Time) error {
	if c.queue == nil || c.workerToken == "" {
		return ErrCrawlDisabled
	}
	if report.Error != "" {
		if len(report.Error) > 1024 {
			report.Error = report.Error[:1024]
		}
		return c.queue.Fail(report.URL, report.LeaseToken, report.Error, report.Permanent, now)
	}
	if len(report.Links) > 1000 {
		return errors.New("crawler report may contain at most 1000 links")
	}
	for _, link := range report.Links {
		if _, err := model.CanonicalizeURL(link); err != nil {
			return fmt.Errorf("invalid discovered link: %w", err)
		}
	}
	documentURL := report.DocumentURL
	if documentURL == "" {
		documentURL = report.URL
	}
	doc, err := model.NormalizeDocument(model.Document{
		URL: documentURL, Title: report.Title, Content: report.Content,
	})
	if err != nil {
		return err
	}
	task, err := c.currentCrawlTask(report.URL)
	if err != nil {
		return err
	}
	if task.Status != "leased" || task.LeaseToken != report.LeaseToken || !task.LeaseUntil.After(now) {
		return crawl.ErrInvalidLease
	}
	if err := c.Upsert(ctx, doc); err != nil {
		return err
	}
	links := report.Links
	nextDepth := task.Depth + 1
	if nextDepth > c.maxCrawlDepth {
		links = nil
	}
	return c.queue.CompleteAndEnqueue(report.URL, report.LeaseToken, links, nextDepth, now)
}

func (c *Coordinator) currentCrawlTask(rawURL string) (*crawl.Task, error) {
	return c.queue.Lookup(rawURL)
}

func (c *Coordinator) CrawlStats() crawl.QueueStats {
	if c.queue == nil {
		return crawl.QueueStats{}
	}
	return c.queue.Stats()
}

func (c *Coordinator) AuthorizeWorker(token string) bool {
	if c.workerToken == "" || token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(c.workerToken), []byte(token)) == 1
}

func (c *Coordinator) Close() error {
	if c.queue == nil {
		return nil
	}
	return c.queue.Close()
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
