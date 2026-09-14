// Package postgres implements the payment service ports against Postgres.
package postgres

import (
	"context"
	"errors"
	"fmt"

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

// legalPredecessors lists, for each status, the statuses a payment may hold
// to legally move to it. It mirrors domain's transition table's inbound
// edges; a payment in any other status, including unknown for succeeded and
// failed, cannot reach it.
var legalPredecessors = map[domain.Status][]string{
	domain.StatusSucceeded:    {string(domain.StatusProcessing), string(domain.StatusReconciling)},
	domain.StatusFailed:       {string(domain.StatusProcessing), string(domain.StatusReconciling)},
	domain.StatusUnknown:      {string(domain.StatusProcessing), string(domain.StatusReconciling)},
	domain.StatusReconciling:  {string(domain.StatusUnknown)},
	domain.StatusManualReview: {string(domain.StatusUnknown), string(domain.StatusReconciling)},
}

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
// The transition is guarded by legalPredecessors[next] in the UPDATE's WHERE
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
// with no edge to next.
func settlePayment(ctx context.Context, tx pgx.Tx, id string, next domain.Status, providerRef string) (domain.Payment, error) {
	const update = `
UPDATE payments
   SET status = $2, provider_reference = $3, updated_at = now()
 WHERE id = $1 AND status = ANY($4)
RETURNING id, order_id, provider_reference, idempotency_key, amount_minor,
          currency, status, attempt_count, last_polled_at, created_at, updated_at`

	p, err := scanPayment(tx.QueryRow(ctx, update, id, next, providerRef, legalPredecessors[next]))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Payment{}, classifyMissingTransition(ctx, tx, id, next)
	}
	if err != nil {
		return domain.Payment{}, fmt.Errorf("payment: settle %s to %s: %w", id, next, err)
	}
	return p, nil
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
