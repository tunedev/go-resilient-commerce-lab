// Package domain holds the payment state machine. It performs no I/O.
package domain

import (
	"fmt"
	"time"
)

// Status is the lifecycle state of a payment.
type Status string

// The payment lifecycle. "Unknown" is a first-class state: it means the
// outcome of a charge attempt was never learned, not that the payment failed.
const (
	StatusProcessing   Status = "processing"
	StatusSucceeded    Status = "succeeded"
	StatusFailed       Status = "failed"
	StatusUnknown      Status = "unknown"
	StatusReconciling  Status = "reconciling"
	StatusManualReview Status = "manual_review"
)

// transitions is the complete set of legal edges. A status absent as a key is
// terminal. There is no edge from unknown to succeeded or to failed: a
// payment whose outcome is unknown must be reconciled against the provider,
// or handed to a human, before it can be called settled either way.
var transitions = map[Status][]Status{
	StatusProcessing:  {StatusSucceeded, StatusFailed, StatusUnknown},
	StatusUnknown:     {StatusReconciling, StatusManualReview},
	StatusReconciling: {StatusSucceeded, StatusFailed, StatusUnknown, StatusManualReview},
}

// allStatuses lists every status in declaration order, so PredecessorsOf can
// walk transitions in a fixed order instead of Go's randomized map order.
var allStatuses = []Status{
	StatusProcessing, StatusSucceeded, StatusFailed, StatusUnknown, StatusReconciling, StatusManualReview,
}

// PredecessorsOf returns the statuses that may legally transition to next, in
// a fixed order, derived from transitions - the only place an edge is
// written. A status nothing transitions to, such as the initial processing,
// returns an empty slice.
func PredecessorsOf(next Status) []Status {
	var predecessors []Status
	for _, from := range allStatuses {
		for _, to := range transitions[from] {
			if to == next {
				predecessors = append(predecessors, from)
				break
			}
		}
	}
	return predecessors
}

// Payment records a charge attempt against an order.
type Payment struct {
	ID                string
	OrderID           string
	ProviderReference string
	IdempotencyKey    string
	AmountMinor       int64
	Currency          string
	Status            Status
	AttemptCount      int
	LastPolledAt      time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// CanTransitionTo reports whether p's current status can move to next.
func (p Payment) CanTransitionTo(next Status) bool {
	for _, allowed := range transitions[p.Status] {
		if allowed == next {
			return true
		}
	}
	return false
}

// TransitionTo moves the payment to next, or returns ErrIllegalTransition and
// leaves the payment unchanged.
func (p *Payment) TransitionTo(next Status) error {
	if !p.CanTransitionTo(next) {
		return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, p.Status, next)
	}
	p.Status = next
	return nil
}

// Validate checks the fields a caller supplies when creating a payment.
func Validate(orderID, currency, paymentMethodID, idempotencyKey string, amountMinor int64) error {
	if orderID == "" {
		return ErrMissingOrderID
	}
	if currency == "" {
		return ErrMissingCurrency
	}
	if paymentMethodID == "" {
		return ErrMissingPaymentMethodID
	}
	if idempotencyKey == "" {
		return ErrMissingIdempotencyKey
	}
	if amountMinor <= 0 {
		return fmt.Errorf("%w: %d", ErrInvalidAmount, amountMinor)
	}
	return nil
}
