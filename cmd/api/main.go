package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/harshk/taskqueue/internal/api"
	"github.com/harshk/taskqueue/internal/config"
	"github.com/harshk/taskqueue/internal/metrics"
	"github.com/harshk/taskqueue/internal/store"
	"github.com/harshk/taskqueue/internal/stream"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if len(cfg.JWTSecret) < 32 {
		return errors.New("JWT_SECRET must contain at least 32 bytes")
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(root)
	defer cancel()

	dataStore, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer dataStore.Close()
	if err := dataStore.Migrate(ctx); err != nil {
		return err
	}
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

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}
	grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(api.JWTInterceptor(cfg.JWTSecret)))
	api.RegisterTaskQueueServer(grpcServer, &api.Service{Store: dataStore, Metrics: appMetrics})
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler(registry))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := dataStore.Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		if err := redisStream.Ping(r.Context()); err != nil {
			http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	httpServer := &http.Server{Addr: cfg.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			logger.Error("gRPC server failed", "error", err)
			cancel()
		}
	}()
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "error", err)
			cancel()
		}
	}()
	go dispatchOutbox(ctx, dataStore, redisStream, appMetrics, cfg, logger)
	logger.Info("task queue API listening", "grpc", cfg.GRPCAddr, "metrics", cfg.MetricsAddr)
	<-ctx.Done()
	grpcServer.GracefulStop()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)
	return nil
}

func dispatchOutbox(ctx context.Context, dataStore *store.Store, redisStream *stream.Redis, appMetrics *metrics.Metrics, cfg config.Config, logger *slog.Logger) {
	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()
	for {
		count, err := dataStore.DispatchBatch(ctx, cfg.BatchSize, redisStream.Publish)
		if err != nil && ctx.Err() == nil {
			logger.Error("dispatch outbox", "error", err)
		}
		if count > 0 {
			appMetrics.Outbox.Add(float64(count))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
