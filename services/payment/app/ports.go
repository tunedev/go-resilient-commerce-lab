// Package app holds the payment service use cases. Port interfaces are
// declared here, on the consumer side, and implemented under adapter/.
package app

import (
	"context"
	"errors"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// ErrDuplicateKey is returned by PaymentStore.Create when the idempotency_key
// unique constraint rejects the insert: a concurrent request carrying the
// same key has already won.
var ErrDuplicateKey = errors.New("idempotency key already claimed")

// PaymentStore persists payments.
type PaymentStore interface {
	// Create writes a processing payment. Returns ErrDuplicateKey when the
	// unique constraint rejects it. No event accompanies it: a payment that has
	// not yet been attempted tells a consumer nothing.
	Create(ctx context.Context, p domain.Payment) error

	// Settle moves a payment to next, records the provider reference and appends
	// the events in one transaction. Returns domain.ErrIllegalTransition when the
	// payment is not in a state with an edge to next.
	Settle(ctx context.Context, id string, next domain.Status, providerRef string, events []outbox.Event) (domain.Payment, error)

	// ByKey returns the payment carrying the idempotency key, or
	// domain.ErrPaymentNotFound.
	ByKey(ctx context.Context, key string) (domain.Payment, error)

	// ByID returns the payment, or domain.ErrPaymentNotFound.
	ByID(ctx context.Context, id string) (domain.Payment, error)

	// ClaimReconcilable moves up to limit payments to reconciling and returns
	// them, oldest touched first by updated_at. A payment already unknown is
	// always a candidate. A payment already reconciling is a candidate too
	// once its updated_at is older than staleAfter: an earlier pass claimed it
	// and never settled it - a crash, a cancelled context, a failed Settle -
	// and it is presumed abandoned. updated_at, not last_polled_at, is both
	// the staleness signal and the sort key, because it is NOT NULL and is
	// stamped unconditionally by every mutating path: a claimed row can never
	// carry a timestamp too empty to ever compare stale again, and ordering
	// by it means a long-abandoned reconciling row always sorts ahead of
	// freshly claimed or freshly arrived rows instead of being starved by
	// them. Reclaiming a stale reconciling row is a lease renewal, not a
	// transition: it stamps attempt_count and last_polled_at and leaves
	// status where it is; unknown -> reconciling is the only status change
	// this makes, and that is the one edge the domain allows out of unknown.
	// Claimed rows are locked for the transaction with FOR UPDATE SKIP LOCKED
	// so a second worker takes different rows rather than queueing; the
	// status guard in the UPDATE is what makes a double claim harmless
	// regardless.
	ClaimReconcilable(ctx context.Context, staleAfter time.Duration, limit int) ([]domain.Payment, error)

	// PromoteStaleProcessing moves payments left in processing for longer than
	// olderThan to unknown, appending one PaymentUnknown event each. A charge
	// was attempted and the outcome was never recorded, which is what unknown
	// means.
	PromoteStaleProcessing(ctx context.Context, olderThan time.Duration, limit int, buildEvent func(domain.Payment) (outbox.Event, error)) (int, error)
}

// ChargeResult is the provider's answer. Definitive is false for every
// outcome that does not say what happened to the money.
type ChargeResult struct {
	Reference  string
	Definitive bool
	Succeeded  bool
}

// ChargeInput is what a charge attempt sends to the provider.
type ChargeInput struct {
	IdempotencyKey  string
	OrderID         string
	AmountMinor     int64
	Currency        string
	PaymentMethodID string
}

// Charger takes money. Only the Charge use case holds one. When Charge
// returns a non-nil error, the ChargeResult it returns alongside it is the
// zero value: callers must not read Reference, Definitive or Succeeded off
// an error return.
type Charger interface {
	Charge(ctx context.Context, in ChargeInput) (ChargeResult, error)
}

// ErrChargeNotFound is returned by ChargeQuerier.ChargeByKey when the
// provider has no charge under the given key.
var ErrChargeNotFound = errors.New("provider has no charge for this key")

// ChargeQuerier asks what happened. It cannot take money: a value typed as
// ChargeQuerier carries no Charge method to call.
type ChargeQuerier interface {
	// ChargeByKey returns the provider's record for the key, or
	// ErrChargeNotFound when the provider has no charge under it.
	ChargeByKey(ctx context.Context, key string) (ChargeResult, error)
}
