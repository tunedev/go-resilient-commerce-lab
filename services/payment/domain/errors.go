package domain

import "errors"

var (
	// ErrIllegalTransition is returned for an edge not present in the state machine.
	ErrIllegalTransition = errors.New("illegal payment status transition")
	// ErrPaymentNotFound is returned when no payment exists for an id.
	ErrPaymentNotFound = errors.New("payment not found")
	// ErrMissingOrderID is returned when order_id is empty.
	ErrMissingOrderID = errors.New("order_id is required")
	// ErrMissingCurrency is returned when currency is empty.
	ErrMissingCurrency = errors.New("currency is required")
	// ErrMissingPaymentMethodID is returned when payment_method_id is empty.
	ErrMissingPaymentMethodID = errors.New("payment_method_id is required")
	// ErrMissingIdempotencyKey is returned when idempotency_key is empty.
	ErrMissingIdempotencyKey = errors.New("idempotency_key is required")
	// ErrInvalidAmount is returned when amount_minor is not positive.
	ErrInvalidAmount = errors.New("amount_minor must be positive")
)
