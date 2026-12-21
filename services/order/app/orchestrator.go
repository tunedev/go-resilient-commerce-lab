package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

// OrderReader reads the order a saga drives.
type OrderReader interface {
	GetOrder(ctx context.Context, id string) (domain.Order, error)
}

// SagaEventPayload is the body of the event a saga's terminal transition emits.
type SagaEventPayload struct {
	OrderID string `json:"order_id"`
	SagaID  string `json:"saga_id"`
	Reason  string `json:"reason"`
}

// Orchestrator runs saga steps against inventory and payments and records
// each result.
type Orchestrator struct {
	sagas     SagaStore
	orders    OrderReader
	inventory Inventory
	payments  Payments
	policy    domain.RetryPolicy
	now       func() time.Time
	logger    *slog.Logger
}

// NewOrchestrator builds the orchestrator.
func NewOrchestrator(sagas SagaStore, orders OrderReader, inventory Inventory, payments Payments,
	policy domain.RetryPolicy, now func() time.Time, logger *slog.Logger) *Orchestrator {
	return &Orchestrator{sagas: sagas, orders: orders, inventory: inventory, payments: payments,
		policy: policy, now: now, logger: logger}
}

// Step runs the saga's current step and records the result. A record
// refused with ErrSagaSuperseded is logged and returns nil.
func (o *Orchestrator) Step(ctx context.Context, s domain.Saga) error {
	err := o.step(ctx, s)
	if errors.Is(err, ErrSagaSuperseded) {
		o.logger.InfoContext(ctx, "saga superseded", slog.String("saga_id", s.ID), slog.String("step", string(s.Step)))
		return nil
	}
	return err
}

func (o *Orchestrator) step(ctx context.Context, s domain.Saga) error {
	order, err := o.orders.GetOrder(ctx, s.OrderID)
	if err != nil {
		return fmt.Errorf("orchestrator: read order: %w", err)
	}
	s, r, err := o.run(ctx, s, &order)
	if err != nil {
		return err
	}
	return o.record(ctx, s, order.Status, r)
}

// run executes the saga's current step. startPayment updates order's status
// when it records the payment_pending edge.
func (o *Orchestrator) run(ctx context.Context, s domain.Saga, order *domain.Order) (domain.Saga, domain.Result, error) {
	switch s.Step {
	case domain.StepReserveInventory:
		return o.reserveAll(ctx, s, *order)
	case domain.StepStartPayment:
		return o.startPayment(ctx, s, order)
	case domain.StepAwaitPayment:
		return o.awaitPayment(ctx, s, *order)
	case domain.StepConfirmOrder:
		return o.commitAll(ctx, s)
	case domain.StepReleaseInventory:
		return o.releaseAll(ctx, s)
	}
	return s, domain.Result{}, fmt.Errorf("orchestrator: unknown step %q", s.Step)
}

func (o *Orchestrator) record(ctx context.Context, s domain.Saga, status domain.Status, r domain.Result) error {
	t, err := domain.Advance(s, status, r, o.policy, o.now())
	if err != nil {
		return fmt.Errorf("orchestrator: advance: %w", err)
	}
	events, err := transitionEvents(t)
	if err != nil {
		return err
	}
	if _, err := o.sagas.Record(ctx, s, t, events); err != nil {
		return fmt.Errorf("orchestrator: record: %w", err)
	}
	o.logTerminal(ctx, t.Saga)
	return nil
}

func transitionEvents(t domain.Transition) ([]outbox.Event, error) {
	if t.OrderEvent == "" {
		return nil, nil
	}
	e, err := outbox.NewEvent("order", t.Saga.OrderID, t.OrderEvent, SagaEventPayload{
		OrderID: t.Saga.OrderID, SagaID: t.Saga.ID, Reason: t.Saga.LastError,
	})
	if err != nil {
		return nil, fmt.Errorf("orchestrator: build event: %w", err)
	}
	return []outbox.Event{e}, nil
}

func (o *Orchestrator) logTerminal(ctx context.Context, s domain.Saga) {
	if s.Status == domain.SagaRunning {
		return
	}
	o.logger.InfoContext(ctx, "saga finished",
		slog.String("saga_id", s.ID), slog.String("order_id", s.OrderID),
		slog.String("step", string(s.Step)), slog.String("status", string(s.Status)))
}

func (o *Orchestrator) reserveAll(ctx context.Context, s domain.Saga, order domain.Order) (domain.Saga, domain.Result, error) {
	var held []domain.HeldReservation
	for _, item := range order.Items {
		key := domain.ItemKey(s.ID, domain.StepReserveInventory, item.SKU)
		id, err := o.inventory.Reserve(ctx, order.ID, item.SKU, item.Quantity, key)
		if errors.Is(err, ErrOutOfStock) {
			return s, domain.Result{Outcome: domain.OutcomeReservationFailed, Reservations: held, Detail: err.Error()}, nil
		}
		if err != nil {
			return s, failure(err), nil
		}
		held = append(held, domain.HeldReservation{SKU: item.SKU, ID: id})
	}
	return s, domain.Result{Outcome: domain.OutcomeReserved, Reservations: held}, nil
}

// startPayment records the payment_pending edge before it charges, so a
// charge is never sent for an order not yet marked payment_pending.
func (o *Orchestrator) startPayment(ctx context.Context, s domain.Saga, order *domain.Order) (domain.Saga, domain.Result, error) {
	t, ok, err := domain.BeginPayment(s, order.Status)
	if err != nil {
		return s, domain.Result{}, fmt.Errorf("orchestrator: begin payment: %w", err)
	}
	if ok {
		if s, err = o.sagas.Record(ctx, s, t, nil); err != nil {
			return s, domain.Result{}, fmt.Errorf("orchestrator: record payment pending: %w", err)
		}
		order.Status = t.OrderTo
	}
	return o.charge(ctx, s, *order)
}

func (o *Orchestrator) awaitPayment(ctx context.Context, s domain.Saga, order domain.Order) (domain.Saga, domain.Result, error) {
	// Extend errors are logged, never fatal.
	_ = forEachHeld(s.Reservations, func(h domain.HeldReservation) error {
		if err := o.inventory.Extend(ctx, h.ID); err != nil {
			o.logger.WarnContext(ctx, "extend reservation failed",
				slog.String("saga_id", s.ID), slog.String("reservation_id", h.ID), slog.Any("error", err))
		}
		return nil
	})
	return o.charge(ctx, s, order)
}

// charge sends the payment under the start_payment key from every payment
// step, so a retry or a poll never charges twice.
func (o *Orchestrator) charge(ctx context.Context, s domain.Saga, order domain.Order) (domain.Saga, domain.Result, error) {
	outcome, err := o.payments.Charge(ctx, ChargeRequest{
		OrderID: order.ID, Currency: order.Currency, PaymentMethodID: order.PaymentMethodID,
		AmountMinor: order.TotalAmount, Key: domain.StepKey(s.ID, domain.StepStartPayment),
	})
	if err != nil {
		return s, failure(err), nil
	}
	return s, domain.Result{Outcome: outcome}, nil
}

func (o *Orchestrator) commitAll(ctx context.Context, s domain.Saga) (domain.Saga, domain.Result, error) {
	err := forEachHeld(s.Reservations, func(h domain.HeldReservation) error {
		return o.inventory.Commit(ctx, h.ID)
	})
	switch {
	case err == nil:
		return s, domain.Result{Outcome: domain.OutcomeCommitted}, nil
	case errors.Is(err, ErrCommitRefused):
		return s, domain.Result{Outcome: domain.OutcomeCommitRefused, Detail: err.Error()}, nil
	}
	return s, failure(err), nil
}

// releaseAll maps every error to Transient: compensation retries until it
// succeeds.
func (o *Orchestrator) releaseAll(ctx context.Context, s domain.Saga) (domain.Saga, domain.Result, error) {
	err := forEachHeld(s.Reservations, func(h domain.HeldReservation) error {
		return o.inventory.Release(ctx, h.ID)
	})
	if err != nil {
		return s, domain.Result{Outcome: domain.OutcomeTransient, Detail: err.Error()}, nil
	}
	return s, domain.Result{Outcome: domain.OutcomeReleased}, nil
}

// forEachHeld calls fn for each reservation and stops at the first error.
func forEachHeld(held []domain.HeldReservation, fn func(domain.HeldReservation) error) error {
	for _, h := range held {
		if err := fn(h); err != nil {
			return fmt.Errorf("reservation %s: %w", h.ID, err)
		}
	}
	return nil
}

// failure maps a call error that is not a step's own decision: ErrRejected
// is Rejected, anything else is Transient.
func failure(err error) domain.Result {
	if errors.Is(err, ErrRejected) {
		return domain.Result{Outcome: domain.OutcomeRejected, Detail: err.Error()}
	}
	return domain.Result{Outcome: domain.OutcomeTransient, Detail: err.Error()}
}
