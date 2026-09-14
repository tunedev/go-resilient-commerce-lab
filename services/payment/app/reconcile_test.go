//go:build integration

package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/logger"
	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
	paymentpg "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/provider"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

func newReconcileStore(t *testing.T) (context.Context, *pgxpool.Pool, *paymentpg.Store) {
	t.Helper()
	ctx := context.Background()
	pool := infrapg.StartPostgres(t)
	if err := infrapg.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return ctx, pool, paymentpg.NewStore(pool)
}

func silentLogger() *slog.Logger {
	return logger.New(&bytes.Buffer{}, "test", slog.LevelError)
}

func defaultReconcilerOptions() app.ReconcilerOptions {
	return app.ReconcilerOptions{
		Interval:             time.Hour,
		AgeCap:               time.Hour,
		BatchSize:            10,
		StaleProcessingAfter: time.Hour,
	}
}

// newMockPayServer stands up the real mockpay provider, hanging for hangFor
// on pm_timeout_charged and pm_timeout_uncharged.
func newMockPayServer(t *testing.T, hangFor time.Duration) *httptest.Server {
	t.Helper()
	p := mockpay.New(time.Now)
	p.HangFor = hangFor
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// explodingServer fails the test if the reconciler ever sends it a request.
// Used to prove a code path never queries the provider.
func explodingServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to provider: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	return server
}

func fixedID(id string) func() string {
	return func() string { return id }
}

func chargeCommand(idempotencyKey, paymentMethodID string) app.ChargeCommand {
	return app.ChargeCommand{
		OrderID:         "order_1",
		AmountMinor:     1000,
		Currency:        "USD",
		PaymentMethodID: paymentMethodID,
		IdempotencyKey:  idempotencyKey,
	}
}

func getPaymentStatus(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string) string {
	t.Helper()
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM payments WHERE id = $1`, id).Scan(&status); err != nil {
		t.Fatalf("getPaymentStatus %s: %v", id, err)
	}
	return status
}

func assertOutboxCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, paymentID, eventType string, want int) {
	t.Helper()
	var got int
	err := pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_events WHERE aggregate_id = $1 AND event_type = $2`,
		paymentID, eventType,
	).Scan(&got)
	if err != nil {
		t.Fatalf("count outbox events: %v", err)
	}
	if got != want {
		t.Errorf("outbox events (%s, %s) = %d, want %d", paymentID, eventType, got, want)
	}
}

// seedUnknownPayment writes a payment directly at status unknown, bypassing
// both the Charge use case and the domain state machine, so reconcile tests
// can set up a payment already awaiting reconciliation.
func seedUnknownPayment(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, key string, createdAt time.Time) {
	t.Helper()
	const insert = `
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status, created_at, updated_at)
VALUES ($1, 'order_1', $2, 1000, 'USD', 'unknown', $3, $3)`
	if _, err := pool.Exec(ctx, insert, id, key, createdAt); err != nil {
		t.Fatalf("seed unknown payment %s: %v", id, err)
	}
}

// seedProcessingPayment writes a payment directly at status processing with
// updatedAt as its updated_at, so PromoteStaleProcessing tests can control
// how stale the row is without waiting.
func seedProcessingPayment(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, key string, updatedAt time.Time) {
	t.Helper()
	const insert = `
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status, updated_at)
VALUES ($1, 'order_1', $2, 1000, 'USD', 'processing', $3)`
	if _, err := pool.Exec(ctx, insert, id, key, updatedAt); err != nil {
		t.Fatalf("seed processing payment %s: %v", id, err)
	}
}

// seedReconcilingPayment writes a payment directly at status reconciling
// with leasedAt as both its updated_at (the staleness signal the claim
// checks) and its last_polled_at, so reclaim tests can control how stale or
// fresh the lease looks without waiting.
func seedReconcilingPayment(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, key string, leasedAt time.Time) {
	t.Helper()
	const insert = `
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status, attempt_count, last_polled_at, updated_at)
VALUES ($1, 'order_1', $2, 1000, 'USD', 'reconciling', 1, $3, $3)`
	if _, err := pool.Exec(ctx, insert, id, key, leasedAt); err != nil {
		t.Fatalf("seed reconciling payment %s: %v", id, err)
	}
}

func buildTestUnknownEvent(p domain.Payment) (outbox.Event, error) {
	return outbox.NewEvent("payment", p.ID, "PaymentUnknown", map[string]string{
		"payment_id": p.ID,
		"order_id":   p.OrderID,
	})
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}

// TestPromoteStaleProcessingPromotesAStaleRow would pass if
// PromoteStaleProcessing left a row stranded in processing untouched instead
// of moving it to unknown, or skipped writing the PaymentUnknown event.
func TestPromoteStaleProcessingPromotesAStaleRow(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedProcessingPayment(t, ctx, pool, "pay_stale", "key_stale", time.Now().Add(-time.Hour))

	n, err := store.PromoteStaleProcessing(ctx, 5*time.Minute, 10, buildTestUnknownEvent)
	if err != nil {
		t.Fatalf("PromoteStaleProcessing: %v", err)
	}
	if n != 1 {
		t.Errorf("promoted = %d, want 1", n)
	}
	if status := getPaymentStatus(t, ctx, pool, "pay_stale"); status != string(domain.StatusUnknown) {
		t.Errorf("status = %q, want unknown", status)
	}
	assertOutboxCount(t, ctx, pool, "pay_stale", "PaymentUnknown", 1)
}

// TestPromoteStaleProcessingLeavesAFreshRowAlone would pass if the olderThan
// comparison fired for a row updated moments ago, which would mark a payment
// still in flight as unknown and send the reconciler to ask about it too
// early.
func TestPromoteStaleProcessingLeavesAFreshRowAlone(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedProcessingPayment(t, ctx, pool, "pay_fresh", "key_fresh", time.Now())

	n, err := store.PromoteStaleProcessing(ctx, 5*time.Minute, 10, buildTestUnknownEvent)
	if err != nil {
		t.Fatalf("PromoteStaleProcessing: %v", err)
	}
	if n != 0 {
		t.Errorf("promoted = %d, want 0", n)
	}
	if status := getPaymentStatus(t, ctx, pool, "pay_fresh"); status != string(domain.StatusProcessing) {
		t.Errorf("status = %q, want processing (unchanged)", status)
	}
}

// TestReconcileResolvesAStaleProcessingPaymentWithinOnePass proves promotion
// and claiming compose within a single ReconcileOnce call: a row stranded in
// processing is promoted to unknown, claimed into reconciling and settled, all
// in one pass. It would pass if ReconcileOnce never wired PromoteStaleProcessing
// into its pass at all, since nothing else would move the row out of
// processing for the claim to ever see it.
func TestReconcileResolvesAStaleProcessingPaymentWithinOnePass(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	server := newMockPayServer(t, 0)
	seedProcessingPayment(t, ctx, pool, "pay_stranded", "key_stranded", time.Now().Add(-2*time.Hour))

	queryClient := provider.NewClient(server.URL, time.Second)
	opts := defaultReconcilerOptions()
	opts.StaleProcessingAfter = time.Hour
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), opts)

	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	// key_stranded was never sent to the provider, so the query the claim
	// triggers finds nothing and the payment settles failed.
	if status := getPaymentStatus(t, ctx, pool, "pay_stranded"); status != string(domain.StatusFailed) {
		t.Errorf("status = %q, want failed", status)
	}
	assertOutboxCount(t, ctx, pool, "pay_stranded", "PaymentUnknown", 1)
	assertOutboxCount(t, ctx, pool, "pay_stranded", "PaymentFailed", 1)
}

// TestReconcileRecoversAStaleReconcilingPayment is the critical-fix proof: a
// payment claimed into reconciling and never settled - a crash, a cancelled
// context, a failed Settle - would strand there forever if ClaimReconcilable
// only ever selected unknown rows, since nothing else reads a reconciling row
// back. It would pass only once the claim's candidate predicate also admits
// a reconciling row whose last_polled_at is older than StaleProcessingAfter.
func TestReconcileRecoversAStaleReconcilingPayment(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	server := newMockPayServer(t, 0)
	seedReconcilingPayment(t, ctx, pool, "pay_stranded_reconciling", "key_stranded_reconciling", time.Now().Add(-2*time.Hour))

	queryClient := provider.NewClient(server.URL, time.Second)
	opts := defaultReconcilerOptions()
	opts.StaleProcessingAfter = time.Hour
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), opts)

	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	if status := getPaymentStatus(t, ctx, pool, "pay_stranded_reconciling"); status != string(domain.StatusFailed) {
		t.Errorf("status = %q, want failed", status)
	}
	assertOutboxCount(t, ctx, pool, "pay_stranded_reconciling", "PaymentFailed", 1)
}

// TestReconcileLeavesAFreshlyLeasedReconcilingPaymentAlone is the mirror of
// TestPromoteStaleProcessingLeavesAFreshRowAlone for the reclaim path: a
// reconciling row leased moments ago by a live worker must not be reclaimed
// by a second pass, or two workers would reconcile the same payment
// concurrently. explodingServer proves the payment was never queried;
// settled counts 0 and an unchanged attempt_count together prove it was
// never reclaimed, since status alone would read "reconciling" either way.
func TestReconcileLeavesAFreshlyLeasedReconcilingPaymentAlone(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedReconcilingPayment(t, ctx, pool, "pay_leased", "key_leased", time.Now())

	server := explodingServer(t)
	queryClient := provider.NewClient(server.URL, time.Second)
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), defaultReconcilerOptions())

	settled, err := reconciler.ReconcileOnce(ctx)
	if err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
	if settled != 0 {
		t.Errorf("settled = %d, want 0", settled)
	}
	if status := getPaymentStatus(t, ctx, pool, "pay_leased"); status != string(domain.StatusReconciling) {
		t.Errorf("status = %q, want reconciling (untouched)", status)
	}
	got, err := store.ByID(ctx, "pay_leased")
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.AttemptCount != 1 {
		t.Errorf("AttemptCount = %d, want 1 (unchanged): a reclaim would have bumped it", got.AttemptCount)
	}
}

// TestReconcileClaimsAStaleReconcilingRowOverAFloodOfFreshUnknownRows proves
// the claim orders candidates by updated_at rather than last_polled_at. A
// long-abandoned reconciling row carries a real, if old, last_polled_at from
// its last claim, while a flood of freshly arrived unknown rows all carry a
// NULL last_polled_at (never claimed). Ordering by last_polled_at NULLS FIRST
// would put every one of those NULLs ahead of the old timestamp no matter how
// stale it is, so with more fresh rows than BatchSize the abandoned row would
// never be claimed at all - reachable in principle, starved in practice.
func TestReconcileClaimsAStaleReconcilingRowOverAFloodOfFreshUnknownRows(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	server := newMockPayServer(t, 0)
	seedReconcilingPayment(t, ctx, pool, "pay_starved", "key_starved", time.Now().Add(-2*time.Hour))
	for i := range 5 {
		id := fmt.Sprintf("pay_flood_%d", i)
		key := fmt.Sprintf("key_flood_%d", i)
		seedUnknownPayment(t, ctx, pool, id, key, time.Now())
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	opts := defaultReconcilerOptions()
	opts.BatchSize = 3
	opts.StaleProcessingAfter = time.Hour
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), opts)

	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	if status := getPaymentStatus(t, ctx, pool, "pay_starved"); status != string(domain.StatusFailed) {
		t.Errorf("status = %q, want failed: the abandoned reconciling row must be claimed even under a flood of fresher unknown rows", status)
	}
}

// TestReconcileDrivesAChargedTimeoutToSucceeded would pass if the reconciler
// failed to find the charge the provider recorded before the client's
// timeout fired, leaving a landed charge stuck unknown.
func TestReconcileDrivesAChargedTimeoutToSucceeded(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	server := newMockPayServer(t, 2*time.Second)

	chargeClient := provider.NewClient(server.URL, 100*time.Millisecond)
	chargeUC := app.NewCharge(store, chargeClient, fixedID("pay_charged_timeout"))
	p, _, err := chargeUC.Execute(ctx, chargeCommand("key_charged_timeout", "pm_timeout_charged"))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if p.Status != domain.StatusUnknown {
		t.Fatalf("Status = %q, want unknown", p.Status)
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), defaultReconcilerOptions())
	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	got, err := store.ByID(ctx, p.ID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.Status != domain.StatusSucceeded {
		t.Errorf("Status = %q, want succeeded", got.Status)
	}
	assertOutboxCount(t, ctx, pool, p.ID, "PaymentSucceeded", 1)
}

// TestReconcileDrivesAnUnchargedTimeoutToFailed is the twin of the test
// above. It would pass if ErrChargeNotFound were mapped to anything other
// than failed, which is the exact bug that would make the reconciler unable
// to tell "definitely never charged" apart from "still do not know".
func TestReconcileDrivesAnUnchargedTimeoutToFailed(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	server := newMockPayServer(t, 2*time.Second)

	chargeClient := provider.NewClient(server.URL, 100*time.Millisecond)
	chargeUC := app.NewCharge(store, chargeClient, fixedID("pay_uncharged_timeout"))
	p, _, err := chargeUC.Execute(ctx, chargeCommand("key_uncharged_timeout", "pm_timeout_uncharged"))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if p.Status != domain.StatusUnknown {
		t.Fatalf("Status = %q, want unknown", p.Status)
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), defaultReconcilerOptions())
	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	got, err := store.ByID(ctx, p.ID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.Status != domain.StatusFailed {
		t.Errorf("Status = %q, want failed", got.Status)
	}
	assertOutboxCount(t, ctx, pool, p.ID, "PaymentFailed", 1)
}

// TestReconcileNeverCharges would pass if the reconciler, or anything it
// calls, ever issued a second POST /charges for the payment it resolves. It
// asked and did not pay.
func TestReconcileNeverCharges(t *testing.T) {
	ctx, _, store := newReconcileStore(t)
	server := newMockPayServer(t, 2*time.Second)
	const key = "key_never_charges"

	chargeClient := provider.NewClient(server.URL, 100*time.Millisecond)
	chargeUC := app.NewCharge(store, chargeClient, fixedID("pay_never_charges"))
	if _, _, err := chargeUC.Execute(ctx, chargeCommand(key, "pm_timeout_charged")); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), defaultReconcilerOptions())
	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	resp, err := http.Get(server.URL + "/admin/stats/" + key)
	if err != nil {
		t.Fatalf("GET /admin/stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var stats struct {
		PostCharges int `json:"post_charges"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.PostCharges != 1 {
		t.Errorf("post_charges = %d, want 1: the reconciler must never POST /charges", stats.PostCharges)
	}
}

// TestReconcileLeavesAPaymentUnknownWhenTheProviderIsUnreachable would pass
// if a transport error from the provider were settled as failed instead of
// returned to unknown, which would record a payment as definitely not
// charged on no evidence at all.
func TestReconcileLeavesAPaymentUnknownWhenTheProviderIsUnreachable(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedUnknownPayment(t, ctx, pool, "pay_unreachable", "key_unreachable", time.Now())

	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()

	queryClient := provider.NewClient(dead.URL, time.Second)
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), defaultReconcilerOptions())
	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	got, err := store.ByID(ctx, "pay_unreachable")
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.Status != domain.StatusUnknown {
		t.Errorf("Status = %q, want unknown", got.Status)
	}
	if got.AttemptCount != 1 {
		t.Errorf("AttemptCount = %d, want 1", got.AttemptCount)
	}
}

// TestReconcileMovesAnAgedPaymentToManualReview would pass if a payment older
// than AgeCap were queried and settled like any other claimed payment,
// instead of being escalated to a human without asking the provider at all.
func TestReconcileMovesAnAgedPaymentToManualReview(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedUnknownPayment(t, ctx, pool, "pay_aged", "key_aged", time.Now().Add(-time.Hour))

	server := explodingServer(t)
	queryClient := provider.NewClient(server.URL, time.Second)
	opts := defaultReconcilerOptions()
	opts.AgeCap = 0
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), opts)
	if _, err := reconciler.ReconcileOnce(ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}

	got, err := store.ByID(ctx, "pay_aged")
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.Status != domain.StatusManualReview {
		t.Errorf("Status = %q, want manual_review", got.Status)
	}
	assertOutboxCount(t, ctx, pool, "pay_aged", "PaymentManualReviewRequired", 1)
}

// TestRunReturnsPromptlyAfterCancellation uses an interval far longer than
// the test's deadline, so the only way Run can return in time is by reacting
// to ctx.Done() rather than waiting on the ticker.
func TestRunReturnsPromptlyAfterCancellation(t *testing.T) {
	ctx, _, store := newReconcileStore(t)
	server := explodingServer(t)
	queryClient := provider.NewClient(server.URL, time.Second)

	opts := defaultReconcilerOptions()
	opts.Interval = time.Hour
	reconciler := app.NewReconciler(store, queryClient, silentLogger(), opts)

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- reconciler.Run(runCtx) }()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Run did not return within 500ms of context cancellation")
	}
}

// flakyStore fails its first remainingFailures calls to ClaimReconcilable,
// then delegates to the wrapped store.
type flakyStore struct {
	app.PaymentStore
	remainingFailures int
	calls             int
}

func (f *flakyStore) ClaimReconcilable(ctx context.Context, staleAfter time.Duration, limit int) ([]domain.Payment, error) {
	f.calls++
	if f.remainingFailures > 0 {
		f.remainingFailures--
		return nil, errors.New("simulated transient database error")
	}
	return f.PaymentStore.ClaimReconcilable(ctx, staleAfter, limit)
}

// TestRunSurvivesAFailingBatch proves a batch error does not stop the loop:
// if Run instead returned the error, done would deliver it before the
// payment is ever resolved, and the wait below would time out.
func TestRunSurvivesAFailingBatch(t *testing.T) {
	ctx, pool, store := newReconcileStore(t)
	seedUnknownPayment(t, ctx, pool, "pay_flaky", "key_flaky", time.Now())

	server := newMockPayServer(t, 0)
	queryClient := provider.NewClient(server.URL, time.Second)

	flaky := &flakyStore{PaymentStore: store, remainingFailures: 2}
	opts := defaultReconcilerOptions()
	opts.Interval = 10 * time.Millisecond
	reconciler := app.NewReconciler(flaky, queryClient, silentLogger(), opts)

	runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- reconciler.Run(runCtx) }()

	waitFor(t, func() bool { return getPaymentStatus(t, ctx, pool, "pay_flaky") == string(domain.StatusFailed) })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if flaky.calls < 3 {
		t.Errorf("ClaimReconcilable called %d times, want at least 3 (2 failures then a success)", flaky.calls)
	}
}
