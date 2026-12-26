package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

var tracer = otel.Tracer("github.com/tunedev/go-resilient-commerce-lab/services/order")

// Stepper advances one claimed saga.
type Stepper interface {
	Step(ctx context.Context, s domain.Saga) error
}

// SagaSweeperOptions configures the saga sweep loop.
type SagaSweeperOptions struct {
	Interval  time.Duration
	Lease     time.Duration
	BatchSize int
}

// SagaSweeper claims due sagas on a timer and steps each one.
type SagaSweeper struct {
	store   SagaStore
	stepper Stepper
	logger  *slog.Logger
	opts    SagaSweeperOptions
}

// NewSagaSweeper builds a sweeper. Several may run concurrently against the
// same store.
func NewSagaSweeper(store SagaStore, stepper Stepper, logger *slog.Logger, opts SagaSweeperOptions) *SagaSweeper {
	return &SagaSweeper{store: store, stepper: stepper, logger: logger, opts: opts}
}

// Run sweeps on every tick of opts.Interval until ctx is cancelled, then
// returns nil. A failing batch is logged, not returned, so the loop keeps
// running and retries on the next tick.
func (s *SagaSweeper) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			n, err := s.SweepOnce(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				s.logger.ErrorContext(ctx, "saga sweep", slog.Any("error", err))
				continue
			}
			if n > 0 {
				s.logger.InfoContext(ctx, "stepped sagas", slog.Int("count", n))
			}
		}
	}
}

// SweepOnce claims one batch and steps each saga in a "saga.advance" span. A
// failing saga is logged and the batch continues. It returns how many sagas
// stepped without error.
func (s *SagaSweeper) SweepOnce(ctx context.Context) (int, error) {
	claimed, err := s.store.ClaimDue(ctx, s.opts.Lease, s.opts.BatchSize)
	if err != nil {
		return 0, err
	}

	stepped := 0
	for _, saga := range claimed {
		if err := s.advance(ctx, saga); err != nil {
			s.logger.ErrorContext(ctx, "saga step",
				slog.String("saga_id", saga.ID), slog.String("step", string(saga.Step)), slog.Any("error", err))
			continue
		}
		stepped++
	}
	return stepped, nil
}

func (s *SagaSweeper) advance(ctx context.Context, saga domain.Saga) error {
	ctx, span := tracer.Start(ctx, "saga.advance")
	defer span.End()
	span.SetAttributes(
		attribute.String("saga.id", saga.ID),
		attribute.String("order.id", saga.OrderID),
		attribute.String("saga.step", string(saga.Step)),
	)

	err := s.stepper.Step(ctx, saga)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
