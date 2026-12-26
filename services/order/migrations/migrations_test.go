//go:build integration

package migrations_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/migrations"
)

const checkViolation = "23514"

func migrate(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	pool := postgres.StartPostgres(t)
	if err := postgres.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return ctx, pool
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func insertOrder(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, status string) {
	t.Helper()
	_, err := pool.Exec(ctx,
		`INSERT INTO orders (id, customer_id, status, total_amount, currency, payment_method_id)
		 VALUES ($1, 'cust-1', $2, 1000, 'USD', 'pm-1')`, id, status)
	if err != nil {
		t.Fatalf("insert order: %v", err)
	}
}

func TestEdgeTableMatchesTheDomain(t *testing.T) {
	ctx, pool := migrate(t)

	rows, err := pool.Query(ctx, `SELECT from_status, to_status FROM order_status_edges`)
	if err != nil {
		t.Fatalf("select edges: %v", err)
	}
	defer rows.Close()
	got := map[[2]string]bool{}
	for rows.Next() {
		var from, to string
		if err := rows.Scan(&from, &to); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[[2]string{from, to}] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}

	want := map[[2]string]bool{}
	for _, e := range domain.Edges() {
		want[[2]string{string(e[0]), string(e[1])}] = true
	}
	for e := range want {
		if !got[e] {
			t.Errorf("edge %v is in the domain but not the table", e)
		}
	}
	for e := range got {
		if !want[e] {
			t.Errorf("edge %v is in the table but not the domain", e)
		}
	}
}

func TestTheTriggerRefusesHandWrittenSQL(t *testing.T) {
	ctx, pool := migrate(t)
	insertOrder(t, ctx, pool, "order-1", "awaiting_reconciliation")

	_, err := pool.Exec(ctx, `UPDATE orders SET status = 'cancelled' WHERE id = 'order-1'`)
	if sqlState(err) != checkViolation {
		t.Fatalf("illegal edge: SQLSTATE = %q (err %v), want %s", sqlState(err), err, checkViolation)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM orders WHERE id = 'order-1'`).Scan(&status); err != nil {
		t.Fatalf("select status: %v", err)
	}
	if status != "awaiting_reconciliation" {
		t.Errorf("status = %q after a refused update, want awaiting_reconciliation", status)
	}

	if _, err := pool.Exec(ctx, `UPDATE orders SET status = 'payment_succeeded' WHERE id = 'order-1'`); err != nil {
		t.Errorf("legal edge refused: %v", err)
	}
}

func insertSaga(ctx context.Context, pool *pgxpool.Pool, step string, cause *string) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO order_sagas (id, order_id, current_step, status, compensation_cause)
		 VALUES ('saga-1', 'order-1', $1, 'running', $2)`, step, cause)
	return err
}

func TestACauseOnlyExistsWhileCompensating(t *testing.T) {
	ctx, pool := migrate(t)
	insertOrder(t, ctx, pool, "order-1", "pending")

	declined, unknown := "payment_declined", "payment_unknown"
	if err := insertSaga(ctx, pool, "await_payment", &declined); sqlState(err) != checkViolation {
		t.Errorf("cause outside release_inventory: SQLSTATE = %q (err %v), want %s", sqlState(err), err, checkViolation)
	}
	if err := insertSaga(ctx, pool, "release_inventory", &unknown); sqlState(err) != checkViolation {
		t.Errorf("unknown cause: SQLSTATE = %q (err %v), want %s", sqlState(err), err, checkViolation)
	}
	if err := insertSaga(ctx, pool, "release_inventory", nil); sqlState(err) != checkViolation {
		t.Errorf("release_inventory without a cause: SQLSTATE = %q (err %v), want %s", sqlState(err), err, checkViolation)
	}
	if err := insertSaga(ctx, pool, "release_inventory", &declined); err != nil {
		t.Errorf("valid compensating saga refused: %v", err)
	}
}
