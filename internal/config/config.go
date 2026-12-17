package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	DatabaseURL    string
	RedisURL       string
	RedisStream    string
	RedisGroup     string
	JWTSecret      []byte
	GRPCAddr       string
	MetricsAddr    string
	WorkerID       string
	BatchSize      int
	PollInterval   time.Duration
	BlockDuration  time.Duration
	ReclaimIdle    time.Duration
	LeaseDuration  time.Duration
	HandlerTimeout time.Duration
	RetryInitial   time.Duration
	RetryMaximum   time.Duration
}

func Load() (Config, error) {
	c := Config{
		DatabaseURL:    os.Getenv("DATABASE_URL"),
		RedisURL:       os.Getenv("REDIS_URL"),
		RedisStream:    env("REDIS_STREAM", "taskqueue:jobs"),
		RedisGroup:     env("REDIS_GROUP", "task-workers"),
		JWTSecret:      []byte(os.Getenv("JWT_SECRET")),
		GRPCAddr:       env("GRPC_ADDR", ":9090"),
		MetricsAddr:    env("METRICS_ADDR", ":9091"),
		WorkerID:       env("WORKER_ID", ""),
		BatchSize:      envInt("OUTBOX_BATCH_SIZE", 100),
		PollInterval:   envDuration("POLL_INTERVAL", 500*time.Millisecond),
		BlockDuration:  envDuration("STREAM_BLOCK_DURATION", 2*time.Second),
		ReclaimIdle:    envDuration("RECLAIM_IDLE", 30*time.Second),
		LeaseDuration:  envDuration("JOB_LEASE_DURATION", 5*time.Minute),
		HandlerTimeout: envDuration("HANDLER_TIMEOUT", 2*time.Minute),
		RetryInitial:   envDuration("RETRY_INITIAL", 2*time.Second),
		RetryMaximum:   envDuration("RETRY_MAXIMUM", 5*time.Minute),
	}
	if c.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}
	if c.RedisURL == "" {
		return Config{}, fmt.Errorf("REDIS_URL is required")
	}
	if c.LeaseDuration <= c.HandlerTimeout {
		return Config{}, fmt.Errorf("JOB_LEASE_DURATION must be longer than HANDLER_TIMEOUT")
	}
	if c.RetryMaximum < c.RetryInitial {
		return Config{}, fmt.Errorf("RETRY_MAXIMUM must be greater than or equal to RETRY_INITIAL")
	}
	if c.WorkerID == "" {
		c.WorkerID = fmt.Sprintf("%s-%d", env("HOSTNAME", "worker-local"), os.Getpid())
	}
	return c, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 {
		return fallback
	}
	return n
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}
