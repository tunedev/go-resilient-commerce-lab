//go:build integration

package migrations_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

func migrate(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	pool := postgres.StartPostgres(t)
	if err := postgres.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return ctx, pool
}

func tableExists(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) bool {
	t.Helper()
	var exists bool
	err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = $1)`,
		table,
	).Scan(&exists)
	if err != nil {
		t.Fatalf("query information_schema.tables: %v", err)
	}
	return exists
}

func TestMigrationsApply(t *testing.T) {
	ctx, pool := migrate(t)

	if !tableExists(t, ctx, pool, "payments") {
		t.Error("payments table was not created")
	}
	if !tableExists(t, ctx, pool, "outbox_events") {
		t.Error("outbox_events table was not created")
	}
}

func insertPayment(ctx context.Context, pool *pgxpool.Pool, id, idempotencyKey string, amountMinor int64, status string) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status)
		 VALUES ($1, 'order-1', $2, $3, 'USD', $4)`,
		id, idempotencyKey, amountMinor, status,
	)
	return err
}

func TestZeroAmountIsRejected(t *testing.T) {
	ctx, pool := migrate(t)

	err := insertPayment(ctx, pool, "pay-1", "idem-1", 0, "processing")
	if err == nil {
		t.Fatal("insert with amount_minor = 0 succeeded, want a CHECK violation")
	}
}

func TestUnknownStatusIsRejected(t *testing.T) {
	ctx, pool := migrate(t)

	err := insertPayment(ctx, pool, "pay-1", "idem-1", 1000, "refunded")
	if err == nil {
		t.Fatal("insert with status = 'refunded' succeeded, want a payments_status_valid violation")
	}
}

func TestDuplicateIdempotencyKeyIsRejected(t *testing.T) {
	ctx, pool := migrate(t)

	if err := insertPayment(ctx, pool, "pay-1", "idem-1", 1000, "processing"); err != nil {
		t.Fatalf("insert first payment: %v", err)
	}

	err := insertPayment(ctx, pool, "pay-2", "idem-1", 1000, "processing")
	if err == nil {
		t.Fatal("second payment with the same idempotency key succeeded, want a unique violation")
	}
}
