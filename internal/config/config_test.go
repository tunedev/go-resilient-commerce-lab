package config_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/config"
)

func TestLoadAppliesDefaults(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")

	cfg, err := config.Load("order")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.ServiceName != "order" {
		t.Errorf("ServiceName = %q, want %q", cfg.ServiceName, "order")
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":8080")
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("ShutdownTimeout = %v, want %v", cfg.ShutdownTimeout, 15*time.Second)
	}
	if cfg.OutboxPollInterval != time.Second {
		t.Errorf("OutboxPollInterval = %v, want %v", cfg.OutboxPollInterval, time.Second)
	}
	if cfg.OTLPEndpoint != "localhost:4317" {
		t.Errorf("OTLPEndpoint = %q, want %q", cfg.OTLPEndpoint, "localhost:4317")
	}
	if cfg.ReservationTTL != 15*time.Minute {
		t.Errorf("ReservationTTL = %v, want %v", cfg.ReservationTTL, 15*time.Minute)
	}
	if cfg.ReservationSweepInterval != 30*time.Second {
		t.Errorf("ReservationSweepInterval = %v, want %v", cfg.ReservationSweepInterval, 30*time.Second)
	}
	if cfg.ProviderBaseURL != "" {
		t.Errorf("ProviderBaseURL = %q, want empty: only the payment service needs it", cfg.ProviderBaseURL)
	}
	if cfg.ProviderTimeout != 5*time.Second {
		t.Errorf("ProviderTimeout = %v, want %v", cfg.ProviderTimeout, 5*time.Second)
	}
	if cfg.ReconcileInterval != 10*time.Second {
		t.Errorf("ReconcileInterval = %v, want %v", cfg.ReconcileInterval, 10*time.Second)
	}
	if cfg.ReconcileAgeCap != 5*time.Minute {
		t.Errorf("ReconcileAgeCap = %v, want %v", cfg.ReconcileAgeCap, 5*time.Minute)
	}
	if cfg.InventoryBaseURL != "" || cfg.PaymentBaseURL != "" {
		t.Errorf("base URLs = %q, %q, want empty", cfg.InventoryBaseURL, cfg.PaymentBaseURL)
	}
	if cfg.SagaSweepInterval != time.Second || cfg.SagaLease != 30*time.Second ||
		cfg.SagaCommandTimeout != 10*time.Second || cfg.SagaMaxRetries != 5 ||
		cfg.SagaRetryBackoff != time.Second || cfg.SagaMaxBackoff != 30*time.Second ||
		cfg.SagaPollInterval != 2*time.Second || cfg.SagaBatchSize != 10 {
		t.Errorf("saga defaults wrong: %+v", cfg)
	}
}

func TestLoadReadsOverrides(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("PROVIDER_BASE_URL", "http://provider.local")
	t.Setenv("HTTP_ADDR", ":9999")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("OUTBOX_POLL_INTERVAL", "250ms")
	t.Setenv("RESERVATION_TTL", "5m")
	t.Setenv("RESERVATION_SWEEP_INTERVAL", "10s")
	t.Setenv("PROVIDER_TIMEOUT", "2s")
	t.Setenv("RECONCILE_INTERVAL", "20s")
	t.Setenv("RECONCILE_AGE_CAP", "1h")
	t.Setenv("INVENTORY_BASE_URL", "http://inv")
	t.Setenv("PAYMENT_BASE_URL", "http://pay")
	t.Setenv("SAGA_SWEEP_INTERVAL", "250ms")
	t.Setenv("SAGA_LEASE", "1m")
	t.Setenv("SAGA_COMMAND_TIMEOUT", "3s")
	t.Setenv("SAGA_MAX_RETRIES", "7")
	t.Setenv("SAGA_RETRY_BACKOFF", "2s")
	t.Setenv("SAGA_MAX_BACKOFF", "45s")
	t.Setenv("SAGA_POLL_INTERVAL", "4s")
	t.Setenv("SAGA_BATCH_SIZE", "25")

	cfg, err := config.Load("order")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.HTTPAddr != ":9999" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":9999")
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
	if cfg.OutboxPollInterval != 250*time.Millisecond {
		t.Errorf("OutboxPollInterval = %v, want %v", cfg.OutboxPollInterval, 250*time.Millisecond)
	}
	if cfg.ReservationTTL != 5*time.Minute {
		t.Errorf("ReservationTTL = %v, want %v", cfg.ReservationTTL, 5*time.Minute)
	}
	if cfg.ReservationSweepInterval != 10*time.Second {
		t.Errorf("ReservationSweepInterval = %v, want %v", cfg.ReservationSweepInterval, 10*time.Second)
	}
	if cfg.ProviderBaseURL != "http://provider.local" {
		t.Errorf("ProviderBaseURL = %q, want %q", cfg.ProviderBaseURL, "http://provider.local")
	}
	if cfg.ProviderTimeout != 2*time.Second {
		t.Errorf("ProviderTimeout = %v, want %v", cfg.ProviderTimeout, 2*time.Second)
	}
	if cfg.ReconcileInterval != 20*time.Second {
		t.Errorf("ReconcileInterval = %v, want %v", cfg.ReconcileInterval, 20*time.Second)
	}
	if cfg.ReconcileAgeCap != time.Hour {
		t.Errorf("ReconcileAgeCap = %v, want %v", cfg.ReconcileAgeCap, time.Hour)
	}
	if cfg.InventoryBaseURL != "http://inv" || cfg.PaymentBaseURL != "http://pay" {
		t.Errorf("base URLs = %q, %q", cfg.InventoryBaseURL, cfg.PaymentBaseURL)
	}
	if cfg.SagaSweepInterval != 250*time.Millisecond || cfg.SagaLease != time.Minute ||
		cfg.SagaCommandTimeout != 3*time.Second || cfg.SagaMaxRetries != 7 ||
		cfg.SagaRetryBackoff != 2*time.Second || cfg.SagaMaxBackoff != 45*time.Second ||
		cfg.SagaPollInterval != 4*time.Second || cfg.SagaBatchSize != 25 {
		t.Errorf("saga overrides wrong: %+v", cfg)
	}
}

func TestLoadRejectsMalformedDuration(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("OUTBOX_POLL_INTERVAL", "soon")

	if _, err := config.Load("order"); err == nil {
		t.Fatal("Load accepted a malformed duration, want error")
	}
}

func TestLoadRejectsMalformedSagaSetting(t *testing.T) {
	for _, key := range []string{
		"SAGA_SWEEP_INTERVAL", "SAGA_LEASE", "SAGA_COMMAND_TIMEOUT", "SAGA_RETRY_BACKOFF",
		"SAGA_MAX_BACKOFF", "SAGA_POLL_INTERVAL", "SAGA_MAX_RETRIES", "SAGA_BATCH_SIZE",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
			t.Setenv(key, "soon")

			if _, err := config.Load("order"); err == nil {
				t.Fatalf("Load accepted a malformed %s, want error", key)
			}
		})
	}
}

func TestLoadRejectsOutOfRangeValues(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"RECONCILE_AGE_CAP", "0s"},
		{"SAGA_LEASE", "-1s"},
		{"SAGA_BATCH_SIZE", "0"},
		{"SAGA_MAX_RETRIES", "-1"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
			t.Setenv(tc.key, tc.value)

			_, err := config.Load("order")
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Load error = %v, want one naming %s", err, tc.key)
			}
		})
	}
}

func TestLoadAcceptsZeroMaxRetries(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("SAGA_MAX_RETRIES", "0")

	cfg, err := config.Load("order")
	if err != nil || cfg.SagaMaxRetries != 0 {
		t.Fatalf("Load = %d, %v, want 0 and nil", cfg.SagaMaxRetries, err)
	}
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("LOG_LEVEL", "chatty")

	if _, err := config.Load("order"); err == nil {
		t.Fatal("Load accepted an unknown log level, want error")
	}
}
