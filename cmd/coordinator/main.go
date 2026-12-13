package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"distributed-search/internal/coordinator"
	"distributed-search/internal/embedding"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	shardURLs := flag.String("shards", "http://127.0.0.1:8081", "comma-separated ordered shard URLs")
	cacheEntries := flag.Int("cache-entries", 1000, "maximum cached search responses")
	cacheTTL := flag.Duration("cache-ttl", time.Minute, "search cache entry lifetime")
	requestTimeout := flag.Duration("request-timeout", 5*time.Second, "maximum time for shard requests")
	crawlQueue := flag.String("crawl-queue", "data/crawl-queue.jsonl", "durable crawler queue path")
	crawlMaxDepth := flag.Int("crawl-max-depth", 2, "maximum discovered-link depth")
	crawlMaxTasks := flag.Int("crawl-max-tasks", 100000, "maximum outstanding crawler tasks")
	workerToken := flag.String("worker-token", os.Getenv("CRAWL_WORKER_TOKEN"), "shared secret for crawler workers (prefer CRAWL_WORKER_TOKEN)")
	ollamaURL := flag.String("ollama-url", "", "optional Ollama URL for semantic embeddings")
	embeddingModel := flag.String("embedding-model", "all-minilm", "Ollama embedding model name")
	embeddingTimeout := flag.Duration("embedding-timeout", 30*time.Second, "maximum time per embedding request")
	flag.Parse()

	shards := make([]coordinator.Shard, 0)
	for _, rawURL := range strings.Split(*shardURLs, ",") {
		if strings.TrimSpace(rawURL) == "" {
			continue
		}
		shard, err := coordinator.NewShard(rawURL, *requestTimeout)
		if err != nil {
			slog.Error("configure shard", "error", err)
			os.Exit(2)
		}
		shards = append(shards, shard)
	}
	var embedder embedding.Embedder
	if strings.TrimSpace(*ollamaURL) != "" {
		client, err := embedding.NewOllamaClient(*ollamaURL, *embeddingModel, *embeddingTimeout)
		if err != nil {
			slog.Error("configure Ollama embeddings", "error", err)
			os.Exit(2)
		}
		embedder = client
	}
	service, err := coordinator.New(coordinator.Config{
		Shards: shards, CacheEntries: *cacheEntries,
		CacheTTL: *cacheTTL, RequestLimit: *requestTimeout,
		CrawlQueuePath: *crawlQueue, CrawlMaxDepth: *crawlMaxDepth,
		CrawlMaxTasks: *crawlMaxTasks, WorkerToken: strings.TrimSpace(*workerToken),
		Embedder: embedder,
	})
	if err != nil {
		slog.Error("configure coordinator", "error", err)
		os.Exit(2)
	}
	defer func() {
		if err := service.Close(); err != nil {
			slog.Error("close coordinator state", "error", err)
		}
	}()

	server := &http.Server{
		Addr:              *listen,
		Handler:           coordinator.NewHandler(service),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       20 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-shutdown
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			slog.Error("shut down coordinator", "error", err)
		}
	}()

	slog.Info("starting coordinator", "listen", *listen, "shards", len(shards))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("serve coordinator", "error", err)
		os.Exit(1)
	}
}
