// Package app holds the payment service use cases. Port interfaces are
// declared here, on the consumer side, and implemented under adapter/.
package app

import (
	"context"
	"errors"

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
