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
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	shardURLs := flag.String("shards", "http://127.0.0.1:8081", "comma-separated ordered shard URLs")
	cacheEntries := flag.Int("cache-entries", 1000, "maximum cached search responses")
	cacheTTL := flag.Duration("cache-ttl", time.Minute, "search cache entry lifetime")
	requestTimeout := flag.Duration("request-timeout", 5*time.Second, "maximum time for shard requests")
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
	service, err := coordinator.New(coordinator.Config{
		Shards: shards, CacheEntries: *cacheEntries,
		CacheTTL: *cacheTTL, RequestLimit: *requestTimeout,
	})
	if err != nil {
		slog.Error("configure coordinator", "error", err)
		os.Exit(2)
	}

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
