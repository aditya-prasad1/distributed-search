package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-search/internal/crawl"
)

func main() {
	coordinatorURL := flag.String("coordinator", "http://127.0.0.1:8080", "coordinator HTTP URL")
	token := flag.String("token", os.Getenv("CRAWL_WORKER_TOKEN"), "coordinator worker token (prefer CRAWL_WORKER_TOKEN)")
	userAgent := flag.String("user-agent", "DistributedSearchBot/1.0 (+https://example.invalid/bot)", "crawler User-Agent")
	hostDelay := flag.Duration("host-delay", time.Second, "minimum delay between requests to one host")
	robotsTTL := flag.Duration("robots-ttl", time.Hour, "time to cache robots.txt decisions")
	fetchTimeout := flag.Duration("fetch-timeout", 15*time.Second, "maximum time for one page fetch")
	maxBytes := flag.Int64("max-bytes", 2*1024*1024, "maximum downloaded page size")
	pollInterval := flag.Duration("poll-interval", time.Second, "wait between empty queue polls")
	flag.Parse()

	fetcher, err := crawl.NewFetcher(crawl.FetchConfig{
		UserAgent: *userAgent, Timeout: *fetchTimeout, HostDelay: *hostDelay,
		MaxBytes: *maxBytes, RobotsTTL: *robotsTTL,
	})
	if err != nil {
		slog.Error("configure crawler", "error", err)
		os.Exit(2)
	}
	worker, err := crawl.NewWorker(crawl.WorkerConfig{
		CoordinatorURL: *coordinatorURL, Token: *token,
		PollInterval: *pollInterval, RequestTimeout: *fetchTimeout + 5*time.Second,
	}, fetcher)
	if err != nil {
		slog.Error("configure crawler worker", "error", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("starting crawler worker", "coordinator", *coordinatorURL, "host_delay", *hostDelay)
	if err := worker.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("crawler worker stopped", "error", err)
		os.Exit(1)
	}
}
