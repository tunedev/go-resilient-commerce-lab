package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// ReconcilerOptions configures the reconcile loop.
type ReconcilerOptions struct {
	Interval  time.Duration
	AgeCap    time.Duration
	BatchSize int

	// StaleProcessingAfter bounds how long a charge attempt, or a
	// reconciliation query, could still plausibly be in flight. Past it, a
	// processing payment is presumed stranded and promoted to unknown, and a
	// reconciling payment is presumed abandoned by whatever pass claimed it
	// and is reclaimed for another attempt.
	StaleProcessingAfter time.Duration
}

// Reconciler resolves payments whose charge outcome is unknown by asking the
// provider what happened. It holds a ChargeQuerier, not a Charger: there is
// no Charge method on the value it holds, so it cannot take money.
type Reconciler struct {
	store   PaymentStore
	querier ChargeQuerier
	logger  *slog.Logger
	opts    ReconcilerOptions
}

// NewReconciler builds a Reconciler.
func NewReconciler(store PaymentStore, querier ChargeQuerier, logger *slog.Logger, opts ReconcilerOptions) *Reconciler {
	return &Reconciler{store: store, querier: querier, logger: logger, opts: opts}
}

// Run reconciles a batch on every tick of opts.Interval until ctx is
// cancelled, then returns nil. A failing batch is logged, not returned, so
// the loop keeps running and retries on the next tick.
func (r *Reconciler) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			n, err := r.ReconcileOnce(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				r.logger.ErrorContext(ctx, "payment reconcile", slog.Any("error", err))
				continue
			}
			if n > 0 {
				r.logger.InfoContext(ctx, "reconciled payments", slog.Int("count", n))
			}
		}
	}
}

// ReconcileOnce promotes payments stranded in processing to unknown, claims a
// batch of reconcilable payments, and settles each one by asking the
// provider or, for one aged past AgeCap, by escalating to manual_review
// without asking. It returns how many claimed payments it settled.
func (r *Reconciler) ReconcileOnce(ctx context.Context) (int, error) {
	if _, err := r.store.PromoteStaleProcessing(ctx, r.opts.StaleProcessingAfter, r.opts.BatchSize, buildUnknownEvent); err != nil {
		return 0, err
	}

	claimed, err := r.store.ClaimReconcilable(ctx, r.opts.StaleProcessingAfter, r.opts.AgeCap, r.opts.BatchSize)
	if err != nil {
		return 0, err
	}

	settled := 0
	for _, p := range claimed {
		if err := r.resolveOne(ctx, p); err != nil {
			r.logger.ErrorContext(ctx, "payment reconcile settle",
				slog.String("payment_id", p.ID), slog.Any("error", err))
			continue
		}
		settled++
	}
	return settled, nil
}

// resolveOne settles one claimed payment. A payment older than AgeCap is
// escalated to manual_review without being queried; every other payment is
// resolved by asking the provider.
func (r *Reconciler) resolveOne(ctx context.Context, p domain.Payment) error {
	if time.Since(p.CreatedAt) > r.opts.AgeCap {
		return r.escalate(ctx, p)
	}

	result, queryErr := r.querier.ChargeByKey(ctx, p.IdempotencyKey)
	next, eventType, resolved := classify(result, queryErr)
	if !resolved {
		_, err := r.store.Settle(ctx, p.ID, domain.StatusUnknown, "", nil)
		return err
	}

	event, err := outbox.NewEvent("payment", p.ID, eventType, PaymentOutcomePayload{
		PaymentID: p.ID,
		OrderID:   p.OrderID,
	})
	if err != nil {
		return err
	}
	_, err = r.store.Settle(ctx, p.ID, next, result.Reference, []outbox.Event{event})
	return err
}

// escalate moves p to manual_review: a payment nobody can resolve becomes a
// human's problem rather than a row polled forever.
func (r *Reconciler) escalate(ctx context.Context, p domain.Payment) error {
	event, err := outbox.NewEvent("payment", p.ID, eventPaymentManualReview, PaymentOutcomePayload{
		PaymentID: p.ID,
		OrderID:   p.OrderID,
	})
	if err != nil {
		return err
	}
	_, err = r.store.Settle(ctx, p.ID, domain.StatusManualReview, "", []outbox.Event{event})
	return err
}

// classify maps the provider's answer for one reconcilable payment to its
// next status and the event type that records it. resolved is false when the
// question could not be answered - any error other than ErrChargeNotFound -
// in which case the payment must return to unknown rather than be settled on
// no evidence.
func classify(result ChargeResult, err error) (next domain.Status, eventType string, resolved bool) {
	switch {
	case err == nil && result.Definitive && result.Succeeded:
		return domain.StatusSucceeded, eventPaymentSucceeded, true
	case err == nil && result.Definitive && !result.Succeeded:
		return domain.StatusFailed, eventPaymentFailed, true
	case errors.Is(err, ErrChargeNotFound):
		return domain.StatusFailed, eventPaymentFailed, true
	default:
		return domain.StatusUnknown, "", false
	}
}

// buildUnknownEvent builds the PaymentUnknown event for a payment promoted
// out of a stranded processing state.
func buildUnknownEvent(p domain.Payment) (outbox.Event, error) {
	return outbox.NewEvent("payment", p.ID, eventPaymentUnknown, PaymentOutcomePayload{
		PaymentID: p.ID,
		OrderID:   p.OrderID,
	})
}
