package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-search/internal/shard"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8081", "HTTP listen address")
	data := flag.String("data", "data/shard-0.jsonl", "append-only document log path")
	flag.Parse()

	store, err := shard.OpenStore(*data)
	if err != nil {
		slog.Error("open shard store", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	server := &http.Server{
		Addr:              *listen,
		Handler:           shard.NewHandler(store),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-shutdown
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			slog.Error("shut down shard server", "error", err)
		}
	}()

	slog.Info("starting shard", "listen", *listen, "data", *data)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("serve shard", "error", err)
		os.Exit(1)
	}
}
