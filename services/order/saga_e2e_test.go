//go:build integration

package order_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/idempotency"
	"github.com/tunedev/go-resilient-commerce-lab/internal/logger"
	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	inventoryhttp "github.com/tunedev/go-resilient-commerce-lab/services/inventory/adapter/http"
	inventorypg "github.com/tunedev/go-resilient-commerce-lab/services/inventory/adapter/postgres"
	inventoryapp "github.com/tunedev/go-resilient-commerce-lab/services/inventory/app"
	inventorydomain "github.com/tunedev/go-resilient-commerce-lab/services/inventory/domain"
	inventorymigrations "github.com/tunedev/go-resilient-commerce-lab/services/inventory/migrations"
	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
	orderhttp "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/http"
	orderinventory "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/inventory"
	orderpayment "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/payment"
	orderpg "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/pricing"
	orderapp "github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
	ordermigrations "github.com/tunedev/go-resilient-commerce-lab/services/order/migrations"
	paymenthttp "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/http"
	paymentpg "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/provider"
	paymentapp "github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	paymentmigrations "github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

const (
	reservationTTL  = 10 * time.Minute
	commandTimeout  = 2 * time.Second
	providerTimeout = 100 * time.Millisecond
)

// system is the three services and the mock provider, each on its own
// httptest.Server, against one Postgres holding a database per service.
type system struct {
	ctx         context.Context
	orders      *pgxpool.Pool
	inventory   *pgxpool.Pool
	payments    *pgxpool.Pool
	stock       *inventorypg.Store
	orderURL    string
	providerURL string
	sweeper     *orderapp.SagaSweeper
	reconciler  *paymentapp.Reconciler
}

func silentLogger() *slog.Logger {
	return logger.New(&bytes.Buffer{}, "test", slog.LevelError)
}

func newSystem(t *testing.T) *system {
	t.Helper()
	ctx := context.Background()
	orders := infrapg.StartPostgres(t)
	migrate(t, ctx, orders, ordermigrations.FS())
	inventory := serviceDatabase(t, ctx, orders, "inventory")
	migrate(t, ctx, inventory, inventorymigrations.FS())
	payments := serviceDatabase(t, ctx, orders, "payments")
	migrate(t, ctx, payments, paymentmigrations.FS())

	providerURL := startProvider(t)
	inventoryURL := startInventory(t, inventory)
	paymentURL, reconciler := startPayment(t, payments, providerURL)
	orderStore := orderpg.NewStore(orders)

	return &system{
		ctx: ctx, orders: orders, inventory: inventory, payments: payments,
		stock:       inventorypg.NewStore(inventory),
		orderURL:    startOrder(t, orders, orderStore),
		providerURL: providerURL,
		sweeper:     newSweeper(orderStore, inventoryURL, paymentURL),
		reconciler:  reconciler,
	}
}

func migrate(t *testing.T, ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) {
	t.Helper()
	if err := infrapg.Migrate(ctx, pool, fsys); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
}

// serviceDatabase creates name on base's server and returns a pool on it.
func serviceDatabase(t *testing.T, ctx context.Context, base *pgxpool.Pool, name string) *pgxpool.Pool {
	t.Helper()
	if _, err := base.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	cfg := base.Config()
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to %s: %v", name, err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func serve(t *testing.T, mux *http.ServeMux) string {
	t.Helper()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL
}

func startProvider(t *testing.T) string {
	t.Helper()
	p := mockpay.New()
	p.HangFor = 2 * time.Second
	mux := http.NewServeMux()
	p.Register(mux)
	return serve(t, mux)
}

func startInventory(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	store := inventorypg.NewStore(pool)
	mux := http.NewServeMux()
	inventoryhttp.Register(mux, inventoryhttp.NewHandler(
		inventoryapp.NewReserve(store, reservationTTL, func() string { return "res_" + uuid.NewString() }),
		inventoryapp.NewManage(store, reservationTTL),
	))
	return serve(t, mux)
}

func startPayment(t *testing.T, pool *pgxpool.Pool, providerURL string) (string, *paymentapp.Reconciler) {
	t.Helper()
	store := paymentpg.NewStore(pool)
	client := provider.NewClient(providerURL, providerTimeout)
	mux := http.NewServeMux()
	paymenthttp.Register(mux, paymenthttp.NewHandler(
		paymentapp.NewCharge(store, client, func() string { return "pay_" + uuid.NewString() }),
		store,
	))
	reconciler := paymentapp.NewReconciler(store, client, silentLogger(), paymentapp.ReconcilerOptions{
		Interval: time.Hour, AgeCap: time.Hour, BatchSize: 10, StaleProcessingAfter: time.Hour,
	})
	return serve(t, mux), reconciler
}

func startOrder(t *testing.T, pool *pgxpool.Pool, store *orderpg.Store) string {
	t.Helper()
	mux := http.NewServeMux()
	orderhttp.Register(mux, orderhttp.NewHandler(
		orderapp.NewCreateOrder(store, pricing.NewStatic(),
			func() string { return "ord_" + uuid.NewString() }, func() string { return "saga_" + uuid.NewString() }),
		orderapp.NewGetOrder(store),
	), idempotency.NewStore(pool))
	return serve(t, mux)
}

func newSweeper(store *orderpg.Store, inventoryURL, paymentURL string) *orderapp.SagaSweeper {
	orchestrator := orderapp.NewOrchestrator(store, store,
		orderinventory.NewClient(inventoryURL, commandTimeout),
		orderpayment.NewClient(paymentURL, commandTimeout),
		domain.RetryPolicy{MaxRetries: 3, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond, PollInterval: 0},
		time.Now, silentLogger(),
	)
	return orderapp.NewSagaSweeper(store, orchestrator, silentLogger(), orderapp.SagaSweeperOptions{
		Interval: time.Hour, Lease: 30 * time.Second, BatchSize: 10,
	})
}

type line struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

// placeOrder creates an order through POST /orders and returns its id.
func (s *system) placeOrder(t *testing.T, paymentMethodID string, items ...line) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"customer_id": "cust_1", "payment_method_id": paymentMethodID, "items": items,
	})
	if err != nil {
		t.Fatalf("marshal order: %v", err)
	}
	req, err := http.NewRequestWithContext(s.ctx, http.MethodPost, s.orderURL+"/orders", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build order request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /orders: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /orders status = %d, want 202", resp.StatusCode)
	}
	var created orderapp.CreateOrderResult
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode order: %v", err)
	}
	return created.OrderID
}

func (s *system) setStock(t *testing.T, sku string, quantity int) {
	t.Helper()
	if _, err := s.stock.SetStock(s.ctx, sku, quantity); err != nil {
		t.Fatalf("SetStock %s: %v", sku, err)
	}
}

// sweepUntil calls SweepOnce until the order reaches want, failing with the
// status history when it does not within maxSweeps.
func (s *system) sweepUntil(t *testing.T, orderID string, want domain.Status, maxSweeps int) {
	t.Helper()
	var history []domain.Status
	for range maxSweeps {
		if _, err := s.sweeper.SweepOnce(s.ctx); err != nil {
			t.Fatalf("SweepOnce: %v", err)
		}
		got := s.orderStatus(t, orderID)
		history = append(history, got)
		if got == want {
			return
		}
	}
	t.Fatalf("order %s did not reach %s in %d sweeps; history %v", orderID, want, maxSweeps, history)
}

func (s *system) reconcile(t *testing.T) {
	t.Helper()
	if _, err := s.reconciler.ReconcileOnce(s.ctx); err != nil {
		t.Fatalf("ReconcileOnce: %v", err)
	}
}

func (s *system) orderStatus(t *testing.T, orderID string) domain.Status {
	t.Helper()
	var status domain.Status
	if err := s.orders.QueryRow(s.ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("select order %s: %v", orderID, err)
	}
	return status
}

type sagaRow struct {
	ID, Step, Status string
}

func (s *system) saga(t *testing.T, orderID string) sagaRow {
	t.Helper()
	var r sagaRow
	err := s.orders.QueryRow(s.ctx,
		`SELECT id, current_step, status FROM order_sagas WHERE order_id = $1`, orderID,
	).Scan(&r.ID, &r.Step, &r.Status)
	if err != nil {
		t.Fatalf("select saga for %s: %v", orderID, err)
	}
	return r
}

type reservationRow struct {
	ID, Status string
	ExpiresAt  time.Time
}

func (s *system) reservation(t *testing.T, orderID, sku string) reservationRow {
	t.Helper()
	var r reservationRow
	err := s.inventory.QueryRow(s.ctx,
		`SELECT id, status, expires_at FROM inventory_reservations WHERE order_id = $1 AND sku = $2`, orderID, sku,
	).Scan(&r.ID, &r.Status, &r.ExpiresAt)
	if err != nil {
		t.Fatalf("select reservation %s/%s: %v", orderID, sku, err)
	}
	return r
}

func (s *system) item(t *testing.T, sku string) inventorydomain.Item {
	t.Helper()
	item, err := s.stock.GetItem(s.ctx, sku)
	if err != nil {
		t.Fatalf("GetItem %s: %v", sku, err)
	}
	return item
}

func (s *system) paymentStatus(t *testing.T, orderID string) string {
	t.Helper()
	var status string
	if err := s.payments.QueryRow(s.ctx, `SELECT status FROM payments WHERE order_id = $1`, orderID).Scan(&status); err != nil {
		t.Fatalf("select payment for %s: %v", orderID, err)
	}
	return status
}

func eventCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, eventType string) int {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE event_type = $1`, eventType).Scan(&got); err != nil {
		t.Fatalf("count %s events: %v", eventType, err)
	}
	return got
}

// postCharges reads how many POST /charges the provider saw under key.
func (s *system) postCharges(t *testing.T, key string) int {
	t.Helper()
	resp, err := http.Get(s.providerURL + "/admin/stats/" + key)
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

func (s *system) assertStock(t *testing.T, sku string, available, reserved int) {
	t.Helper()
	item := s.item(t, sku)
	if item.AvailableQuantity != available || item.ReservedQuantity != reserved {
		t.Errorf("%s stock = available %d reserved %d, want available %d reserved %d",
			sku, item.AvailableQuantity, item.ReservedQuantity, available, reserved)
	}
}

func (s *system) assertSaga(t *testing.T, orderID string, step domain.Step, status domain.SagaStatus) {
	t.Helper()
	got := s.saga(t, orderID)
	if got.Step != string(step) || got.Status != string(status) {
		t.Errorf("saga = step %s status %s, want step %s status %s", got.Step, got.Status, step, status)
	}
}

func assertEvents(t *testing.T, ctx context.Context, pool *pgxpool.Pool, eventType string, want int) {
	t.Helper()
	if got := eventCount(t, ctx, pool, eventType); got != want {
		t.Errorf("%s events = %d, want %d", eventType, got, want)
	}
}

func paymentKey(sagaID string) string {
	return domain.StepKey(sagaID, domain.StepStartPayment)
}

func TestAPaidOrderConfirmsAndCommits(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "playstation-5", 5)
	orderID := s.placeOrder(t, "pm_ok", line{SKU: "playstation-5", Quantity: 2})

	s.sweepUntil(t, orderID, domain.StatusConfirmed, 10)

	s.assertSaga(t, orderID, domain.StepConfirmOrder, domain.SagaCompleted)
	s.assertStock(t, "playstation-5", 3, 0)
	if got := s.reservation(t, orderID, "playstation-5").Status; got != "committed" {
		t.Errorf("reservation status = %s, want committed", got)
	}
	if got := s.paymentStatus(t, orderID); got != "succeeded" {
		t.Errorf("payment status = %s, want succeeded", got)
	}
	assertEvents(t, s.ctx, s.orders, "OrderConfirmed", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationCommitted", 1)
}

func TestADeclinedOrderReleasesAndCancels(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "playstation-5", 5)
	orderID := s.placeOrder(t, "pm_decline", line{SKU: "playstation-5", Quantity: 2})

	s.sweepUntil(t, orderID, domain.StatusCancelled, 10)

	s.assertSaga(t, orderID, domain.StepReleaseInventory, domain.SagaCompensated)
	s.assertStock(t, "playstation-5", 5, 0)
	if got := s.reservation(t, orderID, "playstation-5").Status; got != "released" {
		t.Errorf("reservation status = %s, want released", got)
	}
	if got := s.paymentStatus(t, orderID); got != "failed" {
		t.Errorf("payment status = %s, want failed", got)
	}
	assertEvents(t, s.ctx, s.orders, "OrderCancelled", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationReleased", 1)
}

func TestATimeoutThatChargedConfirmsAndNeverReleases(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "playstation-5", 5)
	orderID := s.placeOrder(t, "pm_timeout_charged", line{SKU: "playstation-5", Quantity: 1})

	s.sweepUntil(t, orderID, domain.StatusAwaitingReconciliation, 10)
	recorded := s.reservation(t, orderID, "playstation-5").ExpiresAt

	for i := range 3 {
		if _, err := s.sweeper.SweepOnce(s.ctx); err != nil {
			t.Fatalf("SweepOnce %d: %v", i, err)
		}
		if got := s.orderStatus(t, orderID); got != domain.StatusAwaitingReconciliation {
			t.Fatalf("sweep %d: order status = %s, want awaiting_reconciliation", i, got)
		}
	}
	held := s.reservation(t, orderID, "playstation-5")
	if held.Status != "reserved" {
		t.Errorf("reservation status while unknown = %s, want reserved", held.Status)
	}
	if !held.ExpiresAt.After(recorded) {
		t.Errorf("reservation expires_at = %v, want later than %v: polling must extend the hold", held.ExpiresAt, recorded)
	}
	s.assertStock(t, "playstation-5", 4, 1)
	s.assertSaga(t, orderID, domain.StepAwaitPayment, domain.SagaRunning)

	s.reconcile(t)
	s.sweepUntil(t, orderID, domain.StatusConfirmed, 10)

	s.assertSaga(t, orderID, domain.StepConfirmOrder, domain.SagaCompleted)
	s.assertStock(t, "playstation-5", 4, 0)
	if got := s.reservation(t, orderID, "playstation-5").Status; got != "committed" {
		t.Errorf("reservation status = %s, want committed", got)
	}
	if got := s.paymentStatus(t, orderID); got != "succeeded" {
		t.Errorf("payment status = %s, want succeeded", got)
	}
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationReleased", 0)
	assertEvents(t, s.ctx, s.orders, "OrderCancelled", 0)
	assertEvents(t, s.ctx, s.orders, "OrderConfirmed", 1)
	if got := s.postCharges(t, paymentKey(s.saga(t, orderID).ID)); got != 1 {
		t.Errorf("post_charges = %d, want 1: polling must never charge again", got)
	}
}

func TestATimeoutThatDidNotChargeCancelsAfterReconciliation(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "playstation-5", 5)
	orderID := s.placeOrder(t, "pm_timeout_uncharged", line{SKU: "playstation-5", Quantity: 1})

	s.sweepUntil(t, orderID, domain.StatusAwaitingReconciliation, 10)
	s.reconcile(t)
	s.sweepUntil(t, orderID, domain.StatusCancelled, 10)

	s.assertSaga(t, orderID, domain.StepReleaseInventory, domain.SagaCompensated)
	s.assertStock(t, "playstation-5", 5, 0)
	if got := s.reservation(t, orderID, "playstation-5").Status; got != "released" {
		t.Errorf("reservation status = %s, want released", got)
	}
	if got := s.paymentStatus(t, orderID); got != "failed" {
		t.Errorf("payment status = %s, want failed", got)
	}
	assertEvents(t, s.ctx, s.orders, "OrderCancelled", 1)
	if got := s.postCharges(t, paymentKey(s.saga(t, orderID).ID)); got != 1 {
		t.Errorf("post_charges = %d, want 1", got)
	}
}

func TestAReservationThatExpiredWhileUnknownEndsInManualReview(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "playstation-5", 5)
	orderID := s.placeOrder(t, "pm_timeout_charged", line{SKU: "playstation-5", Quantity: 1})

	s.sweepUntil(t, orderID, domain.StatusAwaitingReconciliation, 10)
	held := s.reservation(t, orderID, "playstation-5")
	if _, err := s.inventory.Exec(s.ctx,
		`UPDATE inventory_reservations SET expires_at = now() - interval '1 minute' WHERE id = $1`, held.ID); err != nil {
		t.Fatalf("backdate reservation: %v", err)
	}
	expired, err := s.stock.ExpireDue(s.ctx, 10, expiredEvent)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireDue = %d, %v; want 1, nil", expired, err)
	}
	s.reconcile(t)
	s.sweepUntil(t, orderID, domain.StatusManualReview, 10)

	s.assertSaga(t, orderID, domain.StepConfirmOrder, domain.SagaManualReview)
	if got := s.paymentStatus(t, orderID); got != "succeeded" {
		t.Errorf("payment status = %s, want succeeded", got)
	}
	if got := s.reservation(t, orderID, "playstation-5").Status; got != "expired" {
		t.Errorf("reservation status = %s, want expired", got)
	}
	s.assertStock(t, "playstation-5", 5, 0)
	assertEvents(t, s.ctx, s.orders, "OrderManualReviewRequired", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationExpired", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationReleased", 0)
}

func expiredEvent(r inventorydomain.Reservation) (outbox.Event, error) {
	e, err := outbox.NewEvent("reservation", r.ID, "InventoryReservationExpired",
		inventoryapp.ReservationExpiredPayload{ReservationID: r.ID})
	if err != nil {
		return outbox.Event{}, fmt.Errorf("build expired event: %w", err)
	}
	return e, nil
}

func TestSecondItemOutOfStockReleasesTheFirst(t *testing.T) {
	s := newSystem(t)
	s.setStock(t, "switch-2", 1)
	s.setStock(t, "xbox-series-x", 0)
	orderID := s.placeOrder(t, "pm_ok",
		line{SKU: "switch-2", Quantity: 1}, line{SKU: "xbox-series-x", Quantity: 1})

	s.sweepUntil(t, orderID, domain.StatusCancelled, 10)

	s.assertSaga(t, orderID, domain.StepReleaseInventory, domain.SagaCompensated)
	s.assertStock(t, "switch-2", 1, 0)
	s.assertStock(t, "xbox-series-x", 0, 0)
	if got := s.reservation(t, orderID, "switch-2").Status; got != "released" {
		t.Errorf("switch-2 reservation status = %s, want released", got)
	}
	assertEvents(t, s.ctx, s.orders, "OrderCancelled", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationReleased", 1)
	assertEvents(t, s.ctx, s.inventory, "InventoryReservationFailed", 1)
}

func TestAnUnstockedSkuCancelsTheOrder(t *testing.T) {
	s := newSystem(t)
	orderID := s.placeOrder(t, "pm_ok", line{SKU: "playstation-5", Quantity: 1})

	s.sweepUntil(t, orderID, domain.StatusCancelled, 2)

	s.assertSaga(t, orderID, domain.StepReleaseInventory, domain.SagaCompensated)
	assertEvents(t, s.ctx, s.orders, "OrderCancelled", 1)
}
