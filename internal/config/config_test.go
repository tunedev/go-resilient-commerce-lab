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
	t.Setenv("PROVIDER_BASE_URL", "http://provider.local")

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
	if cfg.ProviderBaseURL != "http://provider.local" {
		t.Errorf("ProviderBaseURL = %q, want %q", cfg.ProviderBaseURL, "http://provider.local")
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
}

func TestLoadFailsWithoutRequiredValue(t *testing.T) {
	t.Setenv("DATABASE_DSN", "")
	t.Setenv("PROVIDER_BASE_URL", "http://provider.local")

	_, err := config.Load("order")
	if err == nil {
		t.Fatal("Load succeeded without DATABASE_DSN, want error")
	}
	if !strings.Contains(err.Error(), "DATABASE_DSN") {
		t.Errorf("error %q does not name the missing variable", err)
	}
}

func TestLoadFailsWithoutProviderBaseURL(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("PROVIDER_BASE_URL", "")

	_, err := config.Load("order")
	if err == nil {
		t.Fatal("Load succeeded without PROVIDER_BASE_URL, want error")
	}
	if !strings.Contains(err.Error(), "PROVIDER_BASE_URL") {
		t.Errorf("error %q does not name the missing variable", err)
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
	if cfg.ProviderTimeout != 2*time.Second {
		t.Errorf("ProviderTimeout = %v, want %v", cfg.ProviderTimeout, 2*time.Second)
	}
	if cfg.ReconcileInterval != 20*time.Second {
		t.Errorf("ReconcileInterval = %v, want %v", cfg.ReconcileInterval, 20*time.Second)
	}
	if cfg.ReconcileAgeCap != time.Hour {
		t.Errorf("ReconcileAgeCap = %v, want %v", cfg.ReconcileAgeCap, time.Hour)
	}
}

func TestLoadRejectsMalformedDuration(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("PROVIDER_BASE_URL", "http://provider.local")
	t.Setenv("OUTBOX_POLL_INTERVAL", "soon")

	if _, err := config.Load("order"); err == nil {
		t.Fatal("Load accepted a malformed duration, want error")
	}
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Setenv("DATABASE_DSN", "postgres://localhost/orders")
	t.Setenv("PROVIDER_BASE_URL", "http://provider.local")
	t.Setenv("LOG_LEVEL", "chatty")

	if _, err := config.Load("order"); err == nil {
		t.Fatal("Load accepted an unknown log level, want error")
	}
}
