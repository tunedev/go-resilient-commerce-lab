package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const sagaMetricsTimeout = 2 * time.Second

const sagaGaugeQuery = `
SELECT status, current_step, count(*),
       extract(epoch FROM now() - min(step_started_at))
  FROM order_sagas
 WHERE status IN ('running', 'manual_review')
 GROUP BY status, current_step`

// RegisterSagaMetrics registers two observable gauges read from order_sagas
// on every collection.
func RegisterSagaMetrics(meter metric.Meter, pool *pgxpool.Pool) error {
	active, err := meter.Int64ObservableGauge("saga.active",
		metric.WithUnit("{saga}"),
		metric.WithDescription("Sagas that are running or in manual review."))
	if err != nil {
		return fmt.Errorf("saga.active: %w", err)
	}
	oldest, err := meter.Float64ObservableGauge("saga.oldest_step_age",
		metric.WithUnit("s"),
		metric.WithDescription("Seconds the oldest saga has spent in its current step."))
	if err != nil {
		return fmt.Errorf("saga.oldest_step_age: %w", err)
	}
	callback := func(ctx context.Context, o metric.Observer) error {
		return observeSagas(ctx, pool, o, active, oldest)
	}
	if _, err := meter.RegisterCallback(callback, active, oldest); err != nil {
		return fmt.Errorf("register saga callback: %w", err)
	}
	return nil
}

func observeSagas(ctx context.Context, pool *pgxpool.Pool, o metric.Observer, active metric.Int64Observable, oldest metric.Float64Observable) error {
	ctx, cancel := context.WithTimeout(ctx, sagaMetricsTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, sagaGaugeQuery)
	if err != nil {
		return fmt.Errorf("query saga gauges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var status, step string
		var count int64
		var age float64
		if err := rows.Scan(&status, &step, &count, &age); err != nil {
			return fmt.Errorf("scan saga gauges: %w", err)
		}
		attrs := metric.WithAttributes(
			attribute.String("saga.status", status),
			attribute.String("saga.step", step))
		o.ObserveInt64(active, count, attrs)
		o.ObserveFloat64(oldest, age, attrs)
	}
	return rows.Err()
}
