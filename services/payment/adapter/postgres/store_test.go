//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	paymentpg "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

func newStore(t *testing.T) (context.Context, *pgxpool.Pool, *paymentpg.Store) {
	t.Helper()
	ctx := context.Background()
	pool := infrapg.StartPostgres(t)
	if err := infrapg.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return ctx, pool, paymentpg.NewStore(pool)
}

func samplePayment(id string) domain.Payment {
	return domain.Payment{
		ID:             id,
		OrderID:        "order_1",
		IdempotencyKey: "key_" + id,
		AmountMinor:    1000,
		Currency:       "USD",
		Status:         domain.StatusProcessing,
	}
}

func outcomeEvent(t *testing.T, paymentID string) outbox.Event {
	t.Helper()
	event, err := outbox.NewEvent("payment", paymentID, "PaymentSucceeded", map[string]string{"payment_id": paymentID})
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}
	return event
}

func malformedEvent(paymentID string) outbox.Event {
	return outbox.Event{
		ID:            uuid.New(),
		AggregateType: "payment",
		AggregateID:   paymentID,
		EventType:     "PaymentSucceeded",
		Payload:       json.RawMessage(`{not valid json`),
	}
}

func assertCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, query).Scan(&got); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	if got != want {
		t.Errorf("%s = %d, want %d", query, got, want)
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

// insertPayment writes p directly at status, bypassing the domain state
// machine entirely, to seed rows that Create cannot produce (any status other
// than processing).
func insertPayment(t *testing.T, ctx context.Context, pool *pgxpool.Pool, p domain.Payment, status domain.Status) {
	t.Helper()
	const insert = `
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status)
VALUES ($1, $2, $3, $4, $5, $6)`
	if _, err := pool.Exec(ctx, insert, p.ID, p.OrderID, p.IdempotencyKey, p.AmountMinor, p.Currency, status); err != nil {
		t.Fatalf("insertPayment %s: %v", p.ID, err)
	}
}

func TestCreateWritesTheProcessingPayment(t *testing.T) {
	ctx, pool, store := newStore(t)
	p := samplePayment("pay_1")

	if err := store.Create(ctx, p); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := store.ByID(ctx, p.ID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if got.OrderID != p.OrderID {
		t.Errorf("OrderID = %q, want %q", got.OrderID, p.OrderID)
	}
	if got.IdempotencyKey != p.IdempotencyKey {
		t.Errorf("IdempotencyKey = %q, want %q", got.IdempotencyKey, p.IdempotencyKey)
	}
	if got.AmountMinor != p.AmountMinor {
		t.Errorf("AmountMinor = %d, want %d", got.AmountMinor, p.AmountMinor)
	}
	if got.Currency != p.Currency {
		t.Errorf("Currency = %q, want %q", got.Currency, p.Currency)
	}
	if got.Status != domain.StatusProcessing {
		t.Errorf("Status = %q, want %q", got.Status, domain.StatusProcessing)
	}
	assertCount(t, ctx, pool, `SELECT count(*) FROM payments`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events`, 0)
}

func TestSettleWritesTheStatusAndTheOutboxRowAtomically(t *testing.T) {
	ctx, pool, store := newStore(t)
	p := samplePayment("pay_2")
	if err := store.Create(ctx, p); err != nil {
		t.Fatalf("Create: %v", err)
	}

	settled, err := store.Settle(ctx, p.ID, domain.StatusSucceeded, "ref_1", []outbox.Event{outcomeEvent(t, p.ID)})
	if err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if settled.Status != domain.StatusSucceeded {
		t.Errorf("Status = %q, want %q", settled.Status, domain.StatusSucceeded)
	}

	assertCount(t, ctx, pool,
		`SELECT count(*) FROM outbox_events WHERE aggregate_id = 'pay_2' AND event_type = 'PaymentSucceeded'`, 1)
}

// TestSettleRollsBackEverythingWhenTheOutboxAppendFails proves Settle's status
// update and outbox append share one transaction. Mutation caught: moving
// outbox.Append outside WithTx would leave the status change committed while
// this test still expects it rolled back.
func TestSettleRollsBackEverythingWhenTheOutboxAppendFails(t *testing.T) {
	ctx, pool, store := newStore(t)
	p := samplePayment("pay_3")
	if err := store.Create(ctx, p); err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err := store.Settle(ctx, p.ID, domain.StatusSucceeded, "ref_1", []outbox.Event{malformedEvent(p.ID)})
	if err == nil {
		t.Fatal("Settle succeeded with a malformed event")
	}

	if status := getPaymentStatus(t, ctx, pool, p.ID); status != string(domain.StatusProcessing) {
		t.Errorf("status = %q, want processing (unchanged)", status)
	}
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events`, 0)
}

func TestCreateReturnsDuplicateKeyForARepeatedKey(t *testing.T) {
	ctx, pool, store := newStore(t)
	first := samplePayment("pay_4")
	first.IdempotencyKey = "shared-key"
	if err := store.Create(ctx, first); err != nil {
		t.Fatalf("Create first: %v", err)
	}

	second := samplePayment("pay_4b")
	second.IdempotencyKey = "shared-key"
	err := store.Create(ctx, second)
	if !errors.Is(err, app.ErrDuplicateKey) {
		t.Fatalf("err = %v, want ErrDuplicateKey", err)
	}

	assertCount(t, ctx, pool, `SELECT count(*) FROM payments WHERE idempotency_key = 'shared-key'`, 1)
}

// TestCreateDoesNotMaskAnIDCollisionAsDuplicateKey reuses a payment id with a
// fresh idempotency key: a primary-key violation, not an idempotency-key
// replay. isUniqueViolation must not report ErrDuplicateKey for this - only
// matching the SQLSTATE, without also checking the constraint name, would.
func TestCreateDoesNotMaskAnIDCollisionAsDuplicateKey(t *testing.T) {
	ctx, pool, store := newStore(t)
	first := samplePayment("pay_5")
	if err := store.Create(ctx, first); err != nil {
		t.Fatalf("Create first: %v", err)
	}

	second := samplePayment("pay_5")
	second.IdempotencyKey = "a-fresh-key-not-shared-with-first"
	err := store.Create(ctx, second)
	if err == nil {
		t.Fatal("Create succeeded with a colliding id")
	}
	if errors.Is(err, app.ErrDuplicateKey) {
		t.Fatalf("err = %v, an id collision must not be reported as ErrDuplicateKey", err)
	}

	assertCount(t, ctx, pool, `SELECT count(*) FROM payments WHERE id = 'pay_5'`, 1)
}

func TestSettleMovesProcessingToSucceeded(t *testing.T) {
	ctx, _, store := newStore(t)
	p := samplePayment("pay_6")
	if err := store.Create(ctx, p); err != nil {
		t.Fatalf("Create: %v", err)
	}

	settled, err := store.Settle(ctx, p.ID, domain.StatusSucceeded, "ref_xyz", []outbox.Event{outcomeEvent(t, p.ID)})
	if err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if settled.Status != domain.StatusSucceeded {
		t.Errorf("Status = %q, want %q", settled.Status, domain.StatusSucceeded)
	}
	if settled.ProviderReference != "ref_xyz" {
		t.Errorf("ProviderReference = %q, want ref_xyz", settled.ProviderReference)
	}
}

// TestSettleRefusesToSettleAnUnknownPaymentDirectly is the invariant at the
// database layer. The payment is put into unknown by a raw insert, bypassing
// the domain state machine entirely; Settle must still refuse the edge
// because the WHERE clause, not the Go transition table, is what guards it.
func TestSettleRefusesToSettleAnUnknownPaymentDirectly(t *testing.T) {
	ctx, pool, store := newStore(t)
	p := samplePayment("pay_7")
	insertPayment(t, ctx, pool, p, domain.StatusUnknown)

	_, err := store.Settle(ctx, p.ID, domain.StatusSucceeded, "ref_1", []outbox.Event{outcomeEvent(t, p.ID)})
	if !errors.Is(err, domain.ErrIllegalTransition) {
		t.Fatalf("err = %v, want ErrIllegalTransition", err)
	}

	if status := getPaymentStatus(t, ctx, pool, p.ID); status != string(domain.StatusUnknown) {
		t.Errorf("status = %q, want unknown (unchanged)", status)
	}
}

func TestSettleOnUnknownIDReturnsNotFound(t *testing.T) {
	ctx, _, store := newStore(t)
	_, err := store.Settle(ctx, "missing", domain.StatusSucceeded, "ref_1", []outbox.Event{outcomeEvent(t, "missing")})
	if !errors.Is(err, domain.ErrPaymentNotFound) {
		t.Fatalf("err = %v, want ErrPaymentNotFound", err)
	}
}

func TestByKeyAndByIDReturnNotFoundForAMiss(t *testing.T) {
	ctx, _, store := newStore(t)

	if _, err := store.ByKey(ctx, "missing-key"); !errors.Is(err, domain.ErrPaymentNotFound) {
		t.Errorf("ByKey err = %v, want ErrPaymentNotFound", err)
	}
	if _, err := store.ByID(ctx, "missing-id"); !errors.Is(err, domain.ErrPaymentNotFound) {
		t.Errorf("ByID err = %v, want ErrPaymentNotFound", err)
	}
}
