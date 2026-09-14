package app

import (
	"context"
	"errors"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// Event types recorded against a payment's aggregate. Shared by Charge and
// the Reconciler: both settle a payment to succeeded, failed or unknown.
const (
	eventPaymentSucceeded = "PaymentSucceeded"
	eventPaymentFailed    = "PaymentFailed"
	eventPaymentUnknown   = "PaymentUnknown"
)

// ChargeCommand is a request to charge a payment method for an order.
type ChargeCommand struct {
	OrderID         string
	AmountMinor     int64
	Currency        string
	PaymentMethodID string
	IdempotencyKey  string
}

// PaymentOutcomePayload is the event body for PaymentSucceeded,
// PaymentFailed and PaymentUnknown.
type PaymentOutcomePayload struct {
	PaymentID string `json:"payment_id"`
	OrderID   string `json:"order_id"`
}

// Charge attempts to take payment for an order.
type Charge struct {
	store   PaymentStore
	charger Charger
	newID   func() string
}

// NewCharge builds the use case.
func NewCharge(store PaymentStore, charger Charger, newID func() string) *Charge {
	return &Charge{store: store, charger: charger, newID: newID}
}

// Execute charges cmd.PaymentMethodID for cmd.AmountMinor against
// cmd.OrderID. A repeat carrying a previously used cmd.IdempotencyKey charges
// nothing and returns the payment that key already produced.
//
// The provider's answer maps to the payment's next status by one rule: a
// definitive success is succeeded, a definitive decline is failed, and
// everything else - a non-definitive answer or an error of any kind,
// including a timeout - is unknown. A provider that never said what happened
// to the money does not become a failure on this code's say-so, so this
// method returns no error for an unknown outcome: it is a recorded result,
// not a failed call.
//
// The bool reports whether this call created the payment: true only for the
// path that ran Create and then settled, false on both replay paths - the
// early ByKey hit and the ErrDuplicateKey recovery - and on every error
// return. The HTTP adapter answers 201 or 200 from it.
func (uc *Charge) Execute(ctx context.Context, cmd ChargeCommand) (domain.Payment, bool, error) {
	if err := domain.Validate(cmd.OrderID, cmd.Currency, cmd.PaymentMethodID, cmd.IdempotencyKey, cmd.AmountMinor); err != nil {
		return domain.Payment{}, false, err
	}

	existing, err := uc.store.ByKey(ctx, cmd.IdempotencyKey)
	switch {
	case err == nil:
		return existing, false, nil
	case !errors.Is(err, domain.ErrPaymentNotFound):
		return domain.Payment{}, false, err
	}

	payment := domain.Payment{
		ID:             uc.newID(),
		OrderID:        cmd.OrderID,
		AmountMinor:    cmd.AmountMinor,
		Currency:       cmd.Currency,
		Status:         domain.StatusProcessing,
		IdempotencyKey: cmd.IdempotencyKey,
	}

	switch err := uc.store.Create(ctx, payment); {
	case err == nil:
	case errors.Is(err, ErrDuplicateKey):
		winner, err := uc.store.ByKey(ctx, cmd.IdempotencyKey)
		return winner, false, err
	default:
		return domain.Payment{}, false, err
	}

	result, chargeErr := uc.charger.Charge(ctx, ChargeInput{
		IdempotencyKey:  cmd.IdempotencyKey,
		OrderID:         cmd.OrderID,
		AmountMinor:     cmd.AmountMinor,
		Currency:        cmd.Currency,
		PaymentMethodID: cmd.PaymentMethodID,
	})

	next, eventType := outcome(result, chargeErr)
	event, err := outbox.NewEvent("payment", payment.ID, eventType, PaymentOutcomePayload{
		PaymentID: payment.ID,
		OrderID:   payment.OrderID,
	})
	if err != nil {
		return domain.Payment{}, false, err
	}

	settled, err := uc.store.Settle(ctx, payment.ID, next, result.Reference, []outbox.Event{event})
	if err != nil {
		return domain.Payment{}, false, err
	}
	return settled, true, nil
}

// outcome maps a provider answer to the payment's next status and the event
// type that records it. failed requires a definitive decline; every other
// shape, error included, is unknown.
func outcome(res ChargeResult, err error) (domain.Status, string) {
	if err == nil && res.Definitive && res.Succeeded {
		return domain.StatusSucceeded, eventPaymentSucceeded
	}
	if err == nil && res.Definitive && !res.Succeeded {
		return domain.StatusFailed, eventPaymentFailed
	}
	return domain.StatusUnknown, eventPaymentUnknown
}
