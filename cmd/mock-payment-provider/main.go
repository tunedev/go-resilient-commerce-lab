// Command mock-payment-provider runs the mock payment provider used by
// scenarios and tests. It holds no database: every charge lives in memory.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/config"
	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
	"github.com/tunedev/go-resilient-commerce-lab/internal/logger"
	"github.com/tunedev/go-resilient-commerce-lab/internal/otelx"
	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
)

const serviceName = "mock-payment-provider"

func main() {
	if err := run(); err != nil {
		slog.Error("mock payment provider exited", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(serviceName)
	if err != nil {
		return err
	}

	log := logger.New(os.Stdout, cfg.ServiceName, cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	providers, err := otelx.Setup(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := providers.Shutdown(flushCtx); err != nil {
			log.Error("telemetry shutdown", slog.Any("error", err))
		}
	}()

	provider := mockpay.New(time.Now)

	mux := http.NewServeMux()
	httpx.Route(mux, "GET /healthz", httpx.Health())
	httpx.Route(mux, "GET /readyz", httpx.Ready(func(context.Context) error { return nil }))
	// Handle, not Route: otelhttp still spans the scrape, but the span keeps
	// its default name instead of joining the route patterns.
	mux.Handle("GET /metrics", httpx.Metrics(providers.Registry))
	provider.Register(mux)

	return httpx.NewServer(httpx.Options{
		Addr:            cfg.HTTPAddr,
		Handler:         mux,
		Logger:          log,
		ShutdownTimeout: cfg.ShutdownTimeout,
	}).Run(ctx)
}
