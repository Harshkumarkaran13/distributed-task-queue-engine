package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/harshk/taskqueue/internal/config"
	"github.com/harshk/taskqueue/internal/metrics"
	"github.com/harshk/taskqueue/internal/store"
	"github.com/harshk/taskqueue/internal/stream"
	"github.com/harshk/taskqueue/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dataStore, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer dataStore.Close()
	redisStream, err := stream.Open(ctx, cfg.RedisURL, cfg.RedisStream, cfg.RedisGroup)
	if err != nil {
		return err
	}
	defer redisStream.Close()

	appMetrics := metrics.New()
	registry := prometheus.NewRegistry()
	if err := appMetrics.Register(registry); err != nil {
		return err
	}
	registry.MustRegister(prometheus.NewGoCollector())
	metricsServer := &http.Server{Addr: cfg.MetricsAddr, Handler: metrics.Handler(registry), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("worker metrics server failed", "error", err)
			stop()
		}
	}()
	instance := &worker.Worker{ID: cfg.WorkerID, Store: dataStore, Stream: redisStream, Config: cfg,
		Handler: worker.Builtins(cfg.WorkerID), Metrics: appMetrics, Logger: logger}
	err = instance.Run(ctx)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsServer.Shutdown(shutdownCtx)
	return err
}
