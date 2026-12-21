//go:build integration

package postgres_test

import (
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	orderpg "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

func TestSagaGaugesReportParkedSagasAndTheOldestAge(t *testing.T) {
	ctx, pool, store := newStore(t)
	due := time.Now()
	for n, age := range []string{"10 minutes", "1 minute", "5 minutes"} {
		seedSaga(t, ctx, store, n+1, domain.StatusPending, due)
		status := "running"
		if n == 2 {
			status = "completed"
		}
		if _, err := pool.Exec(ctx,
			`UPDATE order_sagas SET current_step = 'await_payment', status = $2,
			        step_started_at = now() - $3::interval WHERE order_id = $1`,
			fmt.Sprintf("ord_%d", n+1), status, age); err != nil {
			t.Fatalf("park saga %d: %v", n+1, err)
		}
	}

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	if err := orderpg.RegisterSagaMetrics(meter, pool); err != nil {
		t.Fatalf("RegisterSagaMetrics: %v", err)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	want := attribute.NewSet(attribute.String("saga.status", "running"), attribute.String("saga.step", "await_payment"))
	active := gaugePoints[int64](t, rm, "saga.active")
	if len(active) != 1 || active[want] != 2 {
		t.Fatalf("saga.active = %v, want only running/await_payment = 2", active)
	}
	age := gaugePoints[float64](t, rm, "saga.oldest_step_age")
	if len(age) != 1 || age[want] < 599 || age[want] > 601 {
		t.Fatalf("saga.oldest_step_age = %v, want running/await_payment in [599, 601]", age)
	}
}

func gaugePoints[N int64 | float64](t *testing.T, rm metricdata.ResourceMetrics, name string) map[attribute.Set]N {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[N]); ok && m.Name == name {
				out := map[attribute.Set]N{}
				for _, dp := range g.DataPoints {
					out[dp.Attributes] = dp.Value
				}
				return out
			}
		}
	}
	t.Fatalf("metric %s not collected", name)
	return nil
}
