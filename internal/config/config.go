// Package config loads service configuration from the environment.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the configuration shared by every service binary.
type Config struct {
	ServiceName              string
	HTTPAddr                 string
	DatabaseDSN              string
	OTLPEndpoint             string
	LogLevel                 slog.Level
	OutboxPollInterval       time.Duration
	ShutdownTimeout          time.Duration
	ReservationTTL           time.Duration
	ReservationSweepInterval time.Duration
	ProviderBaseURL          string
	ProviderTimeout          time.Duration
	ReconcileInterval        time.Duration
	ReconcileAgeCap          time.Duration

	InventoryBaseURL   string
	PaymentBaseURL     string
	SagaSweepInterval  time.Duration
	SagaLease          time.Duration
	SagaCommandTimeout time.Duration
	SagaMaxRetries     int
	SagaRetryBackoff   time.Duration
	SagaMaxBackoff     time.Duration
	SagaPollInterval   time.Duration
	SagaBatchSize      int
}

// Load reads configuration for the named service. It returns an error naming
// the first variable that is required but unset, or that holds a malformed value.
func Load(serviceName string) (Config, error) {
	level, err := parseLevel(env("LOG_LEVEL", "info"))
	if err != nil {
		return Config{}, err
	}

	pollInterval, err := parseDuration("OUTBOX_POLL_INTERVAL", time.Second)
	if err != nil {
		return Config{}, err
	}

	shutdownTimeout, err := parseDuration("SHUTDOWN_TIMEOUT", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	reservationTTL, err := parseDuration("RESERVATION_TTL", 15*time.Minute)
	if err != nil {
		return Config{}, err
	}

	reservationSweepInterval, err := parseDuration("RESERVATION_SWEEP_INTERVAL", 30*time.Second)
	if err != nil {
		return Config{}, err
	}

	providerTimeout, err := parseDuration("PROVIDER_TIMEOUT", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	reconcileInterval, err := parseDuration("RECONCILE_INTERVAL", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	reconcileAgeCap, err := parseDuration("RECONCILE_AGE_CAP", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		ServiceName:              serviceName,
		HTTPAddr:                 env("HTTP_ADDR", ":8080"),
		DatabaseDSN:              env("DATABASE_DSN", ""),
		OTLPEndpoint:             env("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
		LogLevel:                 level,
		OutboxPollInterval:       pollInterval,
		ShutdownTimeout:          shutdownTimeout,
		ReservationTTL:           reservationTTL,
		ReservationSweepInterval: reservationSweepInterval,
		ProviderBaseURL:          env("PROVIDER_BASE_URL", ""),
		ProviderTimeout:          providerTimeout,
		ReconcileInterval:        reconcileInterval,
		ReconcileAgeCap:          reconcileAgeCap,
		InventoryBaseURL:         env("INVENTORY_BASE_URL", ""),
		PaymentBaseURL:           env("PAYMENT_BASE_URL", ""),
	}
	if err := loadSaga(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func loadSaga(cfg *Config) error {
	var err error
	durations := []struct {
		key      string
		fallback time.Duration
		dst      *time.Duration
	}{
		{"SAGA_SWEEP_INTERVAL", time.Second, &cfg.SagaSweepInterval},
		{"SAGA_LEASE", 30 * time.Second, &cfg.SagaLease},
		{"SAGA_COMMAND_TIMEOUT", 10 * time.Second, &cfg.SagaCommandTimeout},
		{"SAGA_RETRY_BACKOFF", time.Second, &cfg.SagaRetryBackoff},
		{"SAGA_MAX_BACKOFF", 30 * time.Second, &cfg.SagaMaxBackoff},
		{"SAGA_POLL_INTERVAL", 2 * time.Second, &cfg.SagaPollInterval},
	}
	for _, d := range durations {
		if *d.dst, err = parseDuration(d.key, d.fallback); err != nil {
			return err
		}
	}
	if cfg.SagaMaxRetries, err = parseInt("SAGA_MAX_RETRIES", 5, 0); err != nil {
		return err
	}
	cfg.SagaBatchSize, err = parseInt("SAGA_BATCH_SIZE", 10, 1)
	return err
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// parseDuration reads a positive duration.
func parseDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s: %s is not positive", key, raw)
	}
	return d, nil
}

// parseInt reads an integer of at least minimum.
func parseInt(key string, fallback, minimum int) (int, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	if n < minimum {
		return 0, fmt.Errorf("config: %s: %d is below %d", key, n, minimum)
	}
	return n, nil
}

func parseLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(raw) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("config: LOG_LEVEL: unknown level %q", raw)
	}
}
