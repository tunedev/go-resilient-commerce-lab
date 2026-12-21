package domain

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Step is the saga step that runs next.
type Step string

// The saga steps.
const (
	StepReserveInventory Step = "reserve_inventory"
	StepStartPayment     Step = "start_payment"
	StepAwaitPayment     Step = "await_payment"
	StepConfirmOrder     Step = "confirm_order"
	StepReleaseInventory Step = "release_inventory"
)

// SagaStatus says whether a saga still has work to do.
type SagaStatus string

// The saga statuses. Every status but SagaRunning is terminal.
const (
	SagaRunning      SagaStatus = "running"
	SagaCompleted    SagaStatus = "completed"
	SagaCompensated  SagaStatus = "compensated"
	SagaManualReview SagaStatus = "manual_review"
)

const (
	eventConfirmed    = "OrderConfirmed"
	eventCancelled    = "OrderCancelled"
	eventManualReview = "OrderManualReviewRequired"
	manualPaymentNote = "payment requires manual review"
)

// FailureCause is why a saga compensates. Only the declared causes exist:
// an unknown payment has no cause, so it cannot be compensated.
type FailureCause struct{ name string }

// The compensation causes.
var (
	CauseReservationFailed = FailureCause{name: "reservation_failed"}
	CausePaymentDeclined   = FailureCause{name: "payment_declined"}
)

func (c FailureCause) String() string { return c.name }

// ParseFailureCause maps a stored name back to its cause. The empty string is
// the zero cause; any other unknown name returns ErrNoCause.
func ParseFailureCause(s string) (FailureCause, error) {
	if s == "" {
		return FailureCause{}, nil
	}
	for _, c := range []FailureCause{CauseReservationFailed, CausePaymentDeclined} {
		if c.name == s {
			return c, nil
		}
	}
	return FailureCause{}, fmt.Errorf("%w: %q", ErrNoCause, s)
}

// HeldReservation is one inventory reservation the saga holds.
type HeldReservation struct{ SKU, ID string }

// Saga is the orchestration state of one order.
type Saga struct {
	ID, OrderID   string
	Step          Step
	Status        SagaStatus
	Cause         FailureCause // zero unless Step == StepReleaseInventory
	Reservations  []HeldReservation
	RetryCount    int
	LastError     string
	NextAttemptAt time.Time
	StepStartedAt time.Time
	Version       int64
}

// Outcome classifies the answer a step's call produced.
type Outcome string

// The outcomes Advance accepts.
const (
	OutcomeReserved          Outcome = "InventoryReserved"
	OutcomeReservationFailed Outcome = "InventoryReservationFailed"
	OutcomePaymentSucceeded  Outcome = "PaymentSucceeded"
	OutcomePaymentFailed     Outcome = "PaymentFailed"
	OutcomePaymentUnknown    Outcome = "PaymentUnknown"
	OutcomePaymentManual     Outcome = "PaymentManualReviewRequired"
	OutcomeCommitted         Outcome = "InventoryReservationCommitted"
	OutcomeCommitRefused     Outcome = "InventoryCommitRefused"
	OutcomeReleased          Outcome = "InventoryReservationReleased"
	OutcomeTransient         Outcome = "Transient"
	OutcomeRejected          Outcome = "Rejected"
)

// Result is what running a step produced.
type Result struct {
	Outcome      Outcome
	Reservations []HeldReservation // OutcomeReserved: all held; OutcomeReservationFailed: held before the failure
	Detail       string            // error text for Transient, Rejected and CommitRefused
}

// RetryPolicy bounds transient retries and paces payment polling.
type RetryPolicy struct {
	MaxRetries   int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Jitter       func(time.Duration) time.Duration // applied to the capped backoff; nil is identity
}

func (p RetryPolicy) backoff(retries int) time.Duration {
	return min(p.BaseBackoff<<min(retries, 16), p.MaxBackoff)
}

func (p RetryPolicy) jittered(d time.Duration) time.Duration {
	if p.Jitter == nil {
		return d
	}
	return p.Jitter(d)
}

// EqualJitter returns d/2 plus a random duration in [0, d/2].
func EqualJitter(d time.Duration) time.Duration {
	if d < 2 {
		return d
	}
	half := d / 2
	return half + rand.N(half+1)
}

// Transition is a saga decision: the saga after a result and the order edge
// to apply with it.
type Transition struct {
	Saga       Saga   // the saga after the result; Version is the caller's, the store bumps it
	OrderFrom  Status // meaningful only when OrderTo != ""
	OrderTo    Status // "" when the order is unchanged
	OrderEvent string // "", "OrderConfirmed", "OrderCancelled" or "OrderManualReviewRequired"
}

// NewSaga returns a running saga at its first step, due now.
func NewSaga(id, orderID string, now time.Time) Saga {
	return Saga{
		ID: id, OrderID: orderID, Step: StepReserveInventory, Status: SagaRunning,
		NextAttemptAt: now, StepStartedAt: now,
	}
}

// StepKey is the idempotency key of a saga step.
func StepKey(sagaID string, step Step) string { return sagaID + ":" + string(step) }

// ItemKey is the idempotency key of a per-item saga step.
func ItemKey(sagaID string, step Step, sku string) string { return StepKey(sagaID, step) + ":" + sku }

// Compensate moves the saga to StepReleaseInventory for cause. It returns
// ErrNoCause for the zero cause.
func Compensate(s Saga, cause FailureCause, now time.Time) (Saga, error) {
	if cause == (FailureCause{}) {
		return s, ErrNoCause
	}
	s = moveTo(s, StepReleaseInventory, now)
	s.Cause = cause
	return s, nil
}

// BeginPayment returns the inventory_reserved -> payment_pending edge, taken
// before the payment call. ok is false when the order is already
// payment_pending.
func BeginPayment(s Saga, order Status) (t Transition, ok bool, err error) {
	if s.Step != StepStartPayment {
		return Transition{}, false, fmt.Errorf("%w: begin payment at step %s", ErrIllegalSagaResult, s.Step)
	}
	switch order {
	case StatusInventoryReserved:
		return Transition{Saga: s, OrderFrom: order, OrderTo: StatusPaymentPending}, true, nil
	case StatusPaymentPending:
		return Transition{}, false, nil
	}
	return Transition{}, false, fmt.Errorf("%w: begin payment with order %s", ErrIllegalSagaResult, order)
}

// Advance decides the saga's next state from the result of its current step.
func Advance(s Saga, order Status, r Result, p RetryPolicy, now time.Time) (Transition, error) {
	if s.Status != SagaRunning {
		return Transition{}, illegal(s, r)
	}
	switch r.Outcome {
	case OutcomeReserved, OutcomeReservationFailed:
		return onReservation(s, order, r, now)
	case OutcomePaymentSucceeded, OutcomePaymentFailed, OutcomePaymentUnknown, OutcomePaymentManual:
		return onPayment(s, order, r, p, now)
	case OutcomeCommitted, OutcomeCommitRefused:
		return onCommit(s, order, r)
	case OutcomeReleased:
		return onRelease(s, order, r)
	case OutcomeTransient:
		return onTransient(s, order, r, p, now)
	case OutcomeRejected:
		return onRejected(s, order, r)
	}
	return Transition{}, illegal(s, r)
}

func onReservation(s Saga, order Status, r Result, now time.Time) (Transition, error) {
	if s.Step != StepReserveInventory {
		return Transition{}, illegal(s, r)
	}
	if r.Outcome == OutcomeReserved {
		next := moveTo(s, StepStartPayment, now)
		next.Reservations = r.Reservations
		return withOrder(next, order, StatusInventoryReserved, "")
	}
	next, err := Compensate(s, CauseReservationFailed, now)
	if err != nil {
		return Transition{}, err
	}
	next.Reservations = r.Reservations
	return Transition{Saga: next}, nil
}

func onPayment(s Saga, order Status, r Result, p RetryPolicy, now time.Time) (Transition, error) {
	if s.Step != StepStartPayment && s.Step != StepAwaitPayment {
		return Transition{}, illegal(s, r)
	}
	switch r.Outcome {
	case OutcomePaymentSucceeded:
		return withOrder(moveTo(s, StepConfirmOrder, now), order, StatusPaymentSucceeded, "")
	case OutcomePaymentFailed:
		next, err := Compensate(s, CausePaymentDeclined, now)
		if err != nil {
			return Transition{}, err
		}
		return withOrder(next, order, StatusPaymentFailed, "")
	case OutcomePaymentUnknown:
		return onUnknownPayment(s, order, p, now)
	}
	return escalate(s, order, manualPaymentNote)
}

func onUnknownPayment(s Saga, order Status, p RetryPolicy, now time.Time) (Transition, error) {
	if s.Step == StepAwaitPayment {
		s.RetryCount = 0 // a poll that answers proves the dependency is up
		s.NextAttemptAt = now.Add(p.PollInterval)
		return Transition{Saga: s}, nil
	}
	next := moveTo(s, StepAwaitPayment, now)
	next.NextAttemptAt = now.Add(p.PollInterval)
	return withOrder(next, order, StatusAwaitingReconciliation, "")
}

func onCommit(s Saga, order Status, r Result) (Transition, error) {
	if s.Step != StepConfirmOrder {
		return Transition{}, illegal(s, r)
	}
	if r.Outcome == OutcomeCommitRefused {
		return escalate(s, order, r.Detail)
	}
	s.Status = SagaCompleted
	return withOrder(s, order, StatusConfirmed, eventConfirmed)
}

func onRelease(s Saga, order Status, r Result) (Transition, error) {
	if s.Step != StepReleaseInventory {
		return Transition{}, illegal(s, r)
	}
	s.Status = SagaCompensated
	return withOrder(s, order, StatusCancelled, eventCancelled)
}

// onTransient schedules a retry. Compensation retries without limit; every
// other step escalates once its retries exceed p.MaxRetries.
func onTransient(s Saga, order Status, r Result, p RetryPolicy, now time.Time) (Transition, error) {
	s.NextAttemptAt = now.Add(p.jittered(p.backoff(s.RetryCount)))
	s.RetryCount++
	s.LastError = r.Detail
	if s.Step == StepReleaseInventory || s.RetryCount <= p.MaxRetries {
		return Transition{Saga: s}, nil
	}
	return escalate(s, order, r.Detail)
}

func onRejected(s Saga, order Status, r Result) (Transition, error) {
	if s.Step == StepReleaseInventory {
		return Transition{}, illegal(s, r)
	}
	return escalate(s, order, r.Detail)
}

// moveTo starts step: a fresh retry budget, due now.
func moveTo(s Saga, step Step, now time.Time) Saga {
	s.Step = step
	s.StepStartedAt = now
	s.RetryCount = 0
	s.NextAttemptAt = now
	s.LastError = ""
	return s
}

func escalate(s Saga, order Status, lastError string) (Transition, error) {
	s.Status = SagaManualReview
	s.LastError = lastError
	return withOrder(s, order, StatusManualReview, eventManualReview)
}

func withOrder(s Saga, from, to Status, event string) (Transition, error) {
	if !from.CanTransitionTo(to) {
		return Transition{}, fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, from, to)
	}
	return Transition{Saga: s, OrderFrom: from, OrderTo: to, OrderEvent: event}, nil
}

func illegal(s Saga, r Result) error {
	return fmt.Errorf("%w: %s at step %s with status %s", ErrIllegalSagaResult, r.Outcome, s.Step, s.Status)
}
