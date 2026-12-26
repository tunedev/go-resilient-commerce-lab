// Package postgres implements the payment service ports against Postgres.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres" // aliased: this package is also named postgres
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// pgUniqueViolation is the Postgres SQLSTATE for a unique constraint violation.
const pgUniqueViolation = "23505"

// idempotencyKeyConstraint is the auto-generated name of the UNIQUE
// constraint on payments.idempotency_key.
const idempotencyKeyConstraint = "payments_idempotency_key_key"

// Store is the app.PaymentStore implementation.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore builds a Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Create writes a processing payment.
func (s *Store) Create(ctx context.Context, p domain.Payment) error {
	const insert = `
INSERT INTO payments (id, order_id, idempotency_key, amount_minor, currency, status)
VALUES ($1, $2, $3, $4, $5, $6)`

	_, err := s.pool.Exec(ctx, insert, p.ID, p.OrderID, p.IdempotencyKey, p.AmountMinor, p.Currency, p.Status)
	if err != nil {
		if isUniqueViolation(err, idempotencyKeyConstraint) {
			return app.ErrDuplicateKey
		}
		return fmt.Errorf("payment: create %s: %w", p.ID, err)
	}
	return nil
}

// Settle moves the payment to next and appends events in one transaction.
// The transition is guarded by domain.PredecessorsOf(next) in the UPDATE's WHERE
// clause, so an illegal edge is rejected even if the caller never consulted
// the domain state machine.
func (s *Store) Settle(ctx context.Context, id string, next domain.Status, providerRef string, events []outbox.Event) (domain.Payment, error) {
	var result domain.Payment
	err := infrapg.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		p, err := settlePayment(ctx, tx, id, next, providerRef)
		if err != nil {
			return err
		}
		if err := outbox.Append(ctx, tx, events...); err != nil {
			return err
		}
		result = p
		return nil
	})
	return result, err
}

// settlePayment applies the guarded UPDATE and resolves the ambiguity of
// zero rows affected: the payment either does not exist or is in a status
// with no edge to next. The WHERE clause's predecessor list comes from
// domain.PredecessorsOf, so the database guard always matches the domain
// state machine.
func settlePayment(ctx context.Context, tx pgx.Tx, id string, next domain.Status, providerRef string) (domain.Payment, error) {
	const update = `
UPDATE payments
   SET status = $2, provider_reference = $3, updated_at = now()
 WHERE id = $1 AND status = ANY($4)
RETURNING id, order_id, provider_reference, idempotency_key, amount_minor,
          currency, status, attempt_count, last_polled_at, created_at, updated_at`

	p, err := scanPayment(tx.QueryRow(ctx, update, id, next, providerRef, statusStrings(domain.PredecessorsOf(next))))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, classifyMissingTransition(ctx, tx, id, next)
	}
	if err != nil {
		return domain.Payment{}, fmt.Errorf("payment: settle %s to %s: %w", id, next, err)
	}
	return p, nil
}

// statusStrings converts statuses to strings for the ANY($4) query parameter.
func statusStrings(statuses []domain.Status) []string {
	out := make([]string, len(statuses))
	for i, s := range statuses {
		out[i] = string(s)
	}
	return out
}

// classifyMissingTransition distinguishes a missing payment from one that
// exists but cannot legally move to next.
func classifyMissingTransition(ctx context.Context, tx pgx.Tx, id string, next domain.Status) error {
	var status domain.Status
	err := tx.QueryRow(ctx, `SELECT status FROM payments WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrPaymentNotFound
	}
	if err != nil {
		return fmt.Errorf("payment: read %s status: %w", id, err)
	}
	return fmt.Errorf("%w: %s -> %s", domain.ErrIllegalTransition, status, next)
}

// ByKey returns the payment carrying key.
func (s *Store) ByKey(ctx context.Context, key string) (domain.Payment, error) {
	const query = `
SELECT id, order_id, provider_reference, idempotency_key, amount_minor, currency,
       status, attempt_count, last_polled_at, created_at, updated_at
  FROM payments
 WHERE idempotency_key = $1`

	p, err := scanPayment(s.pool.QueryRow(ctx, query, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, domain.ErrPaymentNotFound
	}
	if err != nil {
		return domain.Payment{}, fmt.Errorf("payment: by key: %w", err)
	}
	return p, nil
}

// ByID returns the payment.
func (s *Store) ByID(ctx context.Context, id string) (domain.Payment, error) {
	const query = `
SELECT id, order_id, provider_reference, idempotency_key, amount_minor, currency,
       status, attempt_count, last_polled_at, created_at, updated_at
  FROM payments
 WHERE id = $1`

	p, err := scanPayment(s.pool.QueryRow(ctx, query, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, domain.ErrPaymentNotFound
	}
	if err != nil {
		return domain.Payment{}, fmt.Errorf("payment: by id: %w", err)
	}
	return p, nil
}

// ClaimReconcilable moves up to limit payments to reconciling and returns
// them, oldest touched first by updated_at. A payment already unknown is
// always a candidate; one already reconciling is a candidate too once its
// updated_at is older than staleAfter, having been abandoned by whatever pass
// claimed it without settling it. updated_at, not last_polled_at, is both the
// staleness signal and the sort key: it is NOT NULL and is stamped
// unconditionally by this claim, by Settle and by promoteOne (the same
// signal claimStaleProcessing already uses for processing rows), so a
// long-abandoned reconciling row always sorts ahead of a row just claimed or
// just arrived - ordering by last_polled_at instead would starve it, since
// promoteOne never touches that column and a flood of freshly promoted
// unknown rows would sort first indefinitely. Reclaiming a stale reconciling
// row is a lease renewal, not a transition: it stamps attempt_count and
// last_polled_at unconditionally and leaves status where it is; unknown ->
// reconciling is the only status change this makes, and that is the one edge
// the domain allows out of unknown. The candidate select and the update run
// as one statement: FOR UPDATE SKIP LOCKED in the CTE means a second
// worker's select skips these rows entirely, and the status guard on the
// UPDATE is what makes a double claim harmless regardless.
func (s *Store) ClaimReconcilable(ctx context.Context, staleAfter time.Duration, limit int) ([]domain.Payment, error) {
	const claim = `
WITH candidates AS (
    SELECT id FROM payments
     WHERE status = 'unknown'
        OR (status = 'reconciling' AND updated_at <= $2)
     ORDER BY updated_at
     LIMIT $1
     FOR UPDATE SKIP LOCKED
)
UPDATE payments
   SET status = 'reconciling', attempt_count = attempt_count + 1,
       last_polled_at = now(), updated_at = now()
 WHERE id IN (SELECT id FROM candidates) AND status IN ('unknown', 'reconciling')
RETURNING id, order_id, provider_reference, idempotency_key, amount_minor,
          currency, status, attempt_count, last_polled_at, created_at, updated_at`

	staleCutoff := time.Now().Add(-staleAfter)

	rows, err := s.pool.Query(ctx, claim, limit, staleCutoff)
	if err != nil {
		return nil, fmt.Errorf("payment: claim reconcilable: %w", err)
	}
	defer rows.Close()

	var claimed []domain.Payment
	for rows.Next() {
		p, err := scanPayment(rows)
		if err != nil {
			return nil, fmt.Errorf("payment: scan claimed payment: %w", err)
		}
		claimed = append(claimed, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("payment: claimed payment rows: %w", err)
	}
	return claimed, nil
}

// PromoteStaleProcessing moves payments left in processing for longer than
// olderThan to unknown, appending one event per promotion, all in one
// transaction.
func (s *Store) PromoteStaleProcessing(ctx context.Context, olderThan time.Duration, limit int, buildEvent func(domain.Payment) (outbox.Event, error)) (int, error) {
	promoted := 0
	err := infrapg.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		stale, err := claimStaleProcessing(ctx, tx, olderThan, limit)
		if err != nil {
			return err
		}
		for _, p := range stale {
			ok, err := promoteOne(ctx, tx, p, buildEvent)
			if err != nil {
				return err
			}
			if ok {
				promoted++
			}
		}
		return nil
	})
	return promoted, err
}

// claimStaleProcessing locks and returns processing payments whose updated_at
// is older than cutoff.
func claimStaleProcessing(ctx context.Context, tx pgx.Tx, olderThan time.Duration, limit int) ([]domain.Payment, error) {
	const query = `
SELECT id, order_id, provider_reference, idempotency_key, amount_minor, currency,
       status, attempt_count, last_polled_at, created_at, updated_at
  FROM payments
 WHERE status = 'processing' AND updated_at <= $1
 ORDER BY updated_at
 LIMIT $2
 FOR UPDATE SKIP LOCKED`

	cutoff := time.Now().Add(-olderThan)
	rows, err := tx.Query(ctx, query, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("payment: claim stale processing: %w", err)
	}
	defer rows.Close()

	var stale []domain.Payment
	for rows.Next() {
		p, err := scanPayment(rows)
		if err != nil {
			return nil, fmt.Errorf("payment: scan stale payment: %w", err)
		}
		stale = append(stale, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("payment: stale payment rows: %w", err)
	}
	return stale, nil
}

// promoteOne moves p to unknown and appends the event buildEvent produces for
// it. It reports false, with no error, when a concurrent call already moved
// p out of processing.
func promoteOne(ctx context.Context, tx pgx.Tx, p domain.Payment, buildEvent func(domain.Payment) (outbox.Event, error)) (bool, error) {
	const update = `
UPDATE payments
   SET status = 'unknown', updated_at = now()
 WHERE id = $1 AND status = 'processing'`

	tag, err := tx.Exec(ctx, update, p.ID)
	if err != nil {
		return false, fmt.Errorf("payment: promote %s to unknown: %w", p.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}

	p.Status = domain.StatusUnknown
	event, err := buildEvent(p)
	if err != nil {
		return false, err
	}
	if err := outbox.Append(ctx, tx, event); err != nil {
		return false, err
	}
	return true, nil
}

// row is satisfied by both pgxpool.Pool.QueryRow and pgx.Tx.QueryRow.
type row interface {
	Scan(dest ...any) error
}

func scanPayment(r row) (domain.Payment, error) {
	var p domain.Payment
	var lastPolledAt pgtype.Timestamptz
	err := r.Scan(&p.ID, &p.OrderID, &p.ProviderReference, &p.IdempotencyKey, &p.AmountMinor,
		&p.Currency, &p.Status, &p.AttemptCount, &lastPolledAt, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		return domain.Payment{}, err
	}
	if lastPolledAt.Valid {
		p.LastPolledAt = lastPolledAt.Time
	}
	return p, nil
}

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation && pgErr.ConstraintName == constraint
}
