package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres" // aliased: this package is also named postgres
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

// claimedSaga is a leased saga with the next_attempt_at it was due at.
type claimedSaga struct {
	saga  domain.Saga
	dueAt time.Time
}

// ClaimDue leases up to limit running sagas due now by moving their
// next_attempt_at lease ahead, and returns them with their reservations,
// oldest due first. The moved next_attempt_at is what keeps a second claimer
// off a leased saga; SKIP LOCKED only spares it the wait.
func (s *Store) ClaimDue(ctx context.Context, lease time.Duration, limit int) ([]domain.Saga, error) {
	claimed, err := claimSagas(ctx, s.pool, lease, limit)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(claimed, func(a, b claimedSaga) int { return a.dueAt.Compare(b.dueAt) })

	sagas := make([]domain.Saga, len(claimed))
	for i, c := range claimed {
		sagas[i] = c.saga
	}
	return sagas, attachReservations(ctx, s.pool, sagas)
}

func claimSagas(ctx context.Context, pool *pgxpool.Pool, lease time.Duration, limit int) ([]claimedSaga, error) {
	const claim = `
UPDATE order_sagas
   SET next_attempt_at = now() + $1::interval, updated_at = now()
 WHERE id IN (SELECT id FROM order_sagas
               WHERE status = 'running' AND next_attempt_at <= now()
               ORDER BY next_attempt_at
               FOR UPDATE SKIP LOCKED
               LIMIT $2)
RETURNING id, order_id, current_step, status, coalesce(compensation_cause, ''), last_error,
          retry_count, next_attempt_at, step_started_at, version, old.next_attempt_at`

	rows, err := pool.Query(ctx, claim, lease.String(), limit)
	if err != nil {
		return nil, fmt.Errorf("order: claim due sagas: %w", err)
	}
	claimed, err := pgx.CollectRows(rows, scanClaimed)
	if err != nil {
		return nil, fmt.Errorf("order: scan claimed saga: %w", err)
	}
	return claimed, nil
}

func scanClaimed(row pgx.CollectableRow) (claimedSaga, error) {
	var c claimedSaga
	var cause string
	err := row.Scan(&c.saga.ID, &c.saga.OrderID, &c.saga.Step, &c.saga.Status, &cause, &c.saga.LastError,
		&c.saga.RetryCount, &c.saga.NextAttemptAt, &c.saga.StepStartedAt, &c.saga.Version, &c.dueAt)
	if err != nil {
		return claimedSaga{}, err
	}
	c.saga.Cause, err = domain.ParseFailureCause(cause)
	return c, err
}

func attachReservations(ctx context.Context, pool *pgxpool.Pool, sagas []domain.Saga) error {
	if len(sagas) == 0 {
		return nil
	}
	const query = `
SELECT saga_id, sku, reservation_id FROM order_saga_reservations
 WHERE saga_id = ANY($1) ORDER BY saga_id, sku`

	ids := make([]string, len(sagas))
	index := make(map[string]int, len(sagas))
	for i, s := range sagas {
		ids[i] = s.ID
		index[s.ID] = i
	}

	rows, err := pool.Query(ctx, query, ids)
	if err != nil {
		return fmt.Errorf("order: select saga reservations: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var sagaID string
		var r domain.HeldReservation
		if err := rows.Scan(&sagaID, &r.SKU, &r.ID); err != nil {
			return fmt.Errorf("order: scan saga reservation: %w", err)
		}
		i := index[sagaID]
		sagas[i].Reservations = append(sagas[i].Reservations, r)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("order: saga reservation rows: %w", err)
	}
	return nil
}

// Record writes t.Saga, the order transition, the saga's reservations and
// events in one transaction. The saga's version guard runs before the order
// guard, so a superseded caller sees ErrSagaSuperseded even when its order
// edge is also illegal by now.
func (s *Store) Record(ctx context.Context, before domain.Saga, t domain.Transition, events []outbox.Event) (domain.Saga, error) {
	saga := t.Saga
	err := infrapg.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		version, err := updateSaga(ctx, tx, before.Version, t.Saga)
		if err != nil {
			return err
		}
		saga.Version = version
		if t.OrderTo != "" {
			if err := transitionOrder(ctx, tx, t.Saga.OrderID, t.OrderTo); err != nil {
				return err
			}
		}
		if err := insertReservations(ctx, tx, t.Saga); err != nil {
			return err
		}
		return outbox.Append(ctx, tx, events...)
	})
	if err != nil {
		return domain.Saga{}, err
	}
	return saga, nil
}

// updateSaga writes saga when its row still holds version, and returns the
// bumped version.
func updateSaga(ctx context.Context, tx pgx.Tx, version int64, saga domain.Saga) (int64, error) {
	const update = `
UPDATE order_sagas
   SET current_step = $3, status = $4, compensation_cause = NULLIF($5, ''), last_error = $6,
       retry_count = $7, next_attempt_at = $8, step_started_at = $9,
       version = version + 1, updated_at = now()
 WHERE id = $1 AND version = $2
RETURNING version`

	var next int64
	err := tx.QueryRow(ctx, update, saga.ID, version, saga.Step, saga.Status, saga.Cause.String(),
		saga.LastError, saga.RetryCount, saga.NextAttemptAt, saga.StepStartedAt).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("%w: saga %s at version %d", app.ErrSagaSuperseded, saga.ID, version)
	}
	if err != nil {
		return 0, fmt.Errorf("order: update saga %s: %w", saga.ID, err)
	}
	return next, nil
}

// transitionOrder moves the order to next when it is in a predecessor of next,
// and otherwise returns domain.ErrIllegalTransition.
func transitionOrder(ctx context.Context, tx pgx.Tx, orderID string, next domain.Status) error {
	const update = `
UPDATE orders SET status = $2, updated_at = now()
 WHERE id = $1 AND status = ANY($3)`

	tag, err := tx.Exec(ctx, update, orderID, next, statusStrings(domain.PredecessorsOf(next)))
	if err != nil {
		return fmt.Errorf("order: transition %s to %s: %w", orderID, next, err)
	}
	if tag.RowsAffected() == 0 {
		return classifyMissingTransition(ctx, tx, orderID, next)
	}
	return nil
}

// statusStrings converts statuses to strings for an ANY query parameter.
func statusStrings(statuses []domain.Status) []string {
	out := make([]string, len(statuses))
	for i, s := range statuses {
		out[i] = string(s)
	}
	return out
}

// classifyMissingTransition distinguishes a missing order from one that exists
// but cannot legally move to next.
func classifyMissingTransition(ctx context.Context, tx pgx.Tx, orderID string, next domain.Status) error {
	var status domain.Status
	err := tx.QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrOrderNotFound
	}
	if err != nil {
		return fmt.Errorf("order: read %s status: %w", orderID, err)
	}
	return fmt.Errorf("%w: %s -> %s", domain.ErrIllegalTransition, status, next)
}

func insertReservations(ctx context.Context, tx pgx.Tx, saga domain.Saga) error {
	const insert = `
INSERT INTO order_saga_reservations (saga_id, sku, reservation_id) VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING`

	for _, r := range saga.Reservations {
		if _, err := tx.Exec(ctx, insert, saga.ID, r.SKU, r.ID); err != nil {
			return fmt.Errorf("order: insert reservation %s for saga %s: %w", r.SKU, saga.ID, err)
		}
	}
	return nil
}
