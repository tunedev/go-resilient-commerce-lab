// Package app holds the order service use cases. Port interfaces are declared
// here, on the consumer side, and implemented under adapter/.
package app

import (
	"context"
	"errors"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/idempotency"
	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

// ErrUnknownSKU is returned when no price exists for a requested sku.
var ErrUnknownSKU = errors.New("unknown sku")

// ErrSagaSuperseded is returned when a saga changed after the caller read it.
var ErrSagaSuperseded = errors.New("saga changed since it was read")

// SagaStore claims due sagas and records their transitions.
type SagaStore interface {
	// ClaimDue leases up to limit running sagas due now and returns them with
	// their reservations, oldest next_attempt_at first.
	ClaimDue(ctx context.Context, lease time.Duration, limit int) ([]domain.Saga, error)

	// Record writes t.Saga, the order transition and events in one transaction,
	// guarded by before.Version. Returns ErrSagaSuperseded when the version
	// moved, and domain.ErrIllegalTransition when the order is not in a
	// predecessor of t.OrderTo.
	Record(ctx context.Context, before domain.Saga, t domain.Transition, events []outbox.Event) (domain.Saga, error)
}

// OrderStore persists orders.
type OrderStore interface {
	// CreateOrder writes the order, its items, its saga, the outbox events and,
	// when completion is not nil, the idempotency completion, in one transaction.
	// Either all of them exist afterwards or none of them do.
	CreateOrder(ctx context.Context, order domain.Order, saga domain.Saga, events []outbox.Event, completion *idempotency.Completion) error

	// GetOrder returns the order, or domain.ErrOrderNotFound.
	GetOrder(ctx context.Context, id string) (domain.Order, error)
}

// Pricer supplies unit prices.
type Pricer interface {
	UnitPrice(ctx context.Context, sku string) (int64, error)
	Currency() string
}

// Answers a remote service gives that the saga treats as decisions rather
// than failures. Any other error from a client is transient.
var (
	ErrOutOfStock    = errors.New("insufficient stock")
	ErrCommitRefused = errors.New("reservation no longer reserved")
	ErrRejected      = errors.New("command rejected")
)

// Inventory holds, confirms and gives back stock.
type Inventory interface {
	// Reserve holds quantity of sku for the order. ErrOutOfStock when the
	// stock is short.
	Reserve(ctx context.Context, orderID, sku string, quantity int, key string) (reservationID string, err error)

	// Commit confirms a held reservation. ErrCommitRefused when it is no
	// longer reserved.
	Commit(ctx context.Context, reservationID string) error

	// Release gives a reservation back. Nil when it is already released or no
	// longer held.
	Release(ctx context.Context, reservationID string) error

	// Extend pushes a reservation's expiry out.
	Extend(ctx context.Context, reservationID string) error
}

// ChargeRequest is one payment attempt. Key is the idempotency key.
type ChargeRequest struct {
	OrderID, Currency, PaymentMethodID, Key string
	AmountMinor                             int64
}

// Payments takes money.
type Payments interface {
	// Charge returns one of OutcomePaymentSucceeded, OutcomePaymentFailed,
	// OutcomePaymentUnknown or OutcomePaymentManual.
	Charge(ctx context.Context, req ChargeRequest) (domain.Outcome, error)
}
