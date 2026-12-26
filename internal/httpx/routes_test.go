package httpx_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
)

// TestRouteLabelsTheRouteOnMetrics proves Route labels http.route on the
// http.server.request.duration metric. It builds the same middleware chain as
// httpx.NewServer: otelhttp.NewHandler wraps RequestID, which wraps
// RequestLogging, which wraps Recovery, which wraps the mux. RequestID clones
// the request with r.WithContext, so a chain that skips it would not exercise
// the bug this test catches.
func TestRouteLabelsTheRouteOnMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	mux := http.NewServeMux()
	httpx.Route(mux, "GET /widgets/{id}", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	handler := httpx.RequestLogging(logger)(httpx.Recovery(logger)(mux))
	handler = httpx.RequestID(handler)
	traced := otelhttp.NewHandler(handler, "http.server", otelhttp.WithMeterProvider(meterProvider))

	req := httptest.NewRequest(http.MethodGet, "/widgets/42", nil)
	traced.ServeHTTP(httptest.NewRecorder(), req)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}

	dp := findDurationDataPoint(t, rm)

	got, ok := dp.Attributes.Value(attribute.Key("http.route"))
	if !ok {
		t.Fatalf("http.server.request.duration attributes = %v, want http.route present", dp.Attributes.ToSlice())
	}
	if want := "GET /widgets/{id}"; got.AsString() != want {
		t.Errorf("http.route = %q, want %q", got.AsString(), want)
	}
}

func findDurationDataPoint(t *testing.T, rm metricdata.ResourceMetrics) metricdata.HistogramDataPoint[float64] {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("http.server.request.duration data = %T, want metricdata.Histogram[float64]", m.Data)
			}
			if len(hist.DataPoints) != 1 {
				t.Fatalf("http.server.request.duration data points = %d, want 1", len(hist.DataPoints))
			}
			return hist.DataPoints[0]
		}
	}
	t.Fatal("http.server.request.duration metric not found")
	return metricdata.HistogramDataPoint[float64]{}
}
