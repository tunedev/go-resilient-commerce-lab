//go:build integration

package payment_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/logger"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
	paymentpg "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/provider"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

func chargeCommand(idempotencyKey, paymentMethodID string) app.ChargeCommand {
	return app.ChargeCommand{
		OrderID:         "order_1",
		AmountMinor:     1000,
		Currency:        "USD",
		PaymentMethodID: paymentMethodID,
		IdempotencyKey:  idempotencyKey,
	}
}

func fixedID(id string) func() string {
	return func() string { return id }
}

func silentLogger() *slog.Logger {
	return logger.New(&bytes.Buffer{}, "test", slog.LevelError)
}

func outboxEventCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, paymentID, eventType string) int {
	t.Helper()
	var got int
	err := pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_events WHERE aggregate_id = $1 AND event_type = $2`,
		paymentID, eventType,
	).Scan(&got)
	if err != nil {
		t.Fatalf("count outbox events (%s, %s): %v", paymentID, eventType, err)
	}
	return got
}

func postCharges(t *testing.T, providerURL, key string) int {
	t.Helper()
	resp, err := http.Get(providerURL + "/admin/stats/" + key)
	if err != nil {
		t.Fatalf("GET /admin/stats/%s: %v", key, err)
	}
	defer func() { _ = resp.Body.Close() }()

	var stats struct {
		PostCharges int `json:"post_charges"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats for %s: %v", key, err)
	}
	return stats.PostCharges
}

// TestATimeoutThatChargedAndATimeoutThatDidNotEndOppositely is Epic C's
// demonstration artifact. It drives the whole service - real Postgres, the
// real mockpay provider behind a real httptest.Server, the real Charge use
// case and the real Reconciler - through both halves of the twin: one
// payment method whose timeout landed a charge, one whose timeout did not.
//
// Before reconciliation the two payments are indistinguishable: same
// status, both with an empty provider_reference, one PaymentUnknown event
// each. That is the problem this service exists to solve. One ReconcileOnce
// pass, which only ever asks the provider what happened, separates them
// into succeeded and failed.
func TestATimeoutThatChargedAndATimeoutThatDidNotEndOppositely(t *testing.T) {
	ctx := context.Background()
	pool := infrapg.StartPostgres(t)
	if err := infrapg.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	mockProvider := mockpay.New(time.Now)
	mockProvider.HangFor = 2 * time.Second
	mux := http.NewServeMux()
	mockProvider.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	store := paymentpg.NewStore(pool)
	chargeClient := provider.NewClient(server.URL, 100*time.Millisecond)
	reconciler := app.NewReconciler(store, chargeClient, silentLogger(), app.ReconcilerOptions{
		Interval:             time.Hour,
		AgeCap:               time.Hour,
		BatchSize:            10,
		StaleProcessingAfter: time.Hour,
	})

	const keyCharged = "key_charged"
	const keyUncharged = "key_uncharged"
	paymentIDCharged := "pay_" + uuid.NewString()
	paymentIDUncharged := "pay_" + uuid.NewString()

	// Step 2: the timeout that landed a charge.
	chargeUC := app.NewCharge(store, chargeClient, fixedID(paymentIDCharged))
	charged, _, err := chargeUC.Execute(ctx, chargeCommand(keyCharged, "pm_timeout_charged"))
	if err != nil {
		t.Fatalf("Execute (charged): %v", err)
	}
	if charged.Status != domain.StatusUnknown {
		t.Fatalf("charged.Status = %q, want unknown", charged.Status)
	}

	// Step 3: the timeout that did not.
	chargeUC = app.NewCharge(store, chargeClient, fixedID(paymentIDUncharged))
	uncharged, _, err := chargeUC.Execute(ctx, chargeCommand(keyUncharged, "pm_timeout_uncharged"))
	if err != nil {
		t.Fatalf("Execute (uncharged): %v", err)
	}
	if uncharged.Status != domain.StatusUnknown {
		t.Fatalf("uncharged.Status = %q, want unknown", uncharged.Status)
	}

	// Step 4: before reconciliation, the two payments are indistinguishable.
	// This is the observation the epic is built on - from the payment
	// service's side, a charge that took the money and one that did not
	// look exactly the same.
	if charged.Status != uncharged.Status {
		t.Fatalf("charged and uncharged payments differ in status before reconciliation: %q vs %q, want identical - they must be indistinguishable", charged.Status, uncharged.Status)
	}
	if charged.ProviderReference != "" || uncharged.ProviderReference != "" {
		t.Fatalf("charged and uncharged payments differ in provider_reference before reconciliation: %q vs %q, want both empty - they must be indistinguishable", charged.ProviderReference, uncharged.ProviderReference)
	}
	if got := outboxEventCount(t, ctx, pool, charged.ID, "PaymentUnknown"); got != 1 {
		t.Fatalf("charged payment has %d PaymentUnknown events, want exactly 1 - it must be indistinguishable from the uncharged payment before reconciliation", got)
	}
	if got := outboxEventCount(t, ctx, pool, uncharged.ID, "PaymentUnknown"); got != 1 {
		t.Fatalf("uncharged payment has %d PaymentUnknown events, want exactly 1 - it must be indistinguishable from the charged payment before reconciliation", got)
	}

	// Step 5: reconcile once.
	settled, err := reconciler.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if settled != 2 {
		t.Fatalf("ReconcileOnce settled %d payments, want 2: both unknown payments must be claimed", settled)
	}

	// Step 6: reconciliation, and only reconciliation, tells the two apart.
	gotCharged, err := store.ByID(ctx, charged.ID)
	if err != nil {
		t.Fatalf("ByID (charged): %v", err)
	}
	if gotCharged.Status != domain.StatusSucceeded {
		t.Errorf("charged.Status after reconcile = %q, want succeeded", gotCharged.Status)
	}
	if gotCharged.ProviderReference == "" {
		t.Errorf("charged.ProviderReference after reconcile is empty, want non-empty")
	}

	gotUncharged, err := store.ByID(ctx, uncharged.ID)
	if err != nil {
		t.Fatalf("ByID (uncharged): %v", err)
	}
	if gotUncharged.Status != domain.StatusFailed {
		t.Errorf("uncharged.Status after reconcile = %q, want failed", gotUncharged.Status)
	}
	if gotUncharged.ProviderReference != "" {
		t.Errorf("uncharged.ProviderReference after reconcile = %q, want empty: the provider holds no charge under this key",
			gotUncharged.ProviderReference)
	}

	// Step 7: the reconciler asked, it never paid.
	if got := postCharges(t, server.URL, keyCharged); got != 1 {
		t.Errorf("post_charges for %s = %d, want 1: the reconciler must never POST /charges", keyCharged, got)
	}
	if got := postCharges(t, server.URL, keyUncharged); got != 1 {
		t.Errorf("post_charges for %s = %d, want 1: the reconciler must never POST /charges", keyUncharged, got)
	}

	// Step 8: exactly one PaymentSucceeded, one PaymentFailed.
	if got := outboxEventCount(t, ctx, pool, charged.ID, "PaymentSucceeded"); got != 1 {
		t.Errorf("charged payment has %d PaymentSucceeded events, want 1", got)
	}
	if got := outboxEventCount(t, ctx, pool, uncharged.ID, "PaymentFailed"); got != 1 {
		t.Errorf("uncharged payment has %d PaymentFailed events, want 1", got)
	}
}
