package httpx

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// Route registers handler at pattern, renames the active server span to the
// route pattern, and labels http.route on the request duration metric.
// ServeMux does not tell an outer middleware which pattern matched, and
// otelhttp reads the matched pattern off its own copy of the request, which
// RequestID's r.WithContext has already left behind. Both the rename and the
// label happen inside the registered handler, which closes over its own
// pattern, so both stay low cardinality.
//
// handler is an http.Handler so that per-route middleware composes without an
// adapter at every call site.
func Route(mux *http.ServeMux, pattern string, handler http.Handler) {
	mux.Handle(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trace.SpanFromContext(r.Context()).SetName(pattern)
		if labeler, ok := otelhttp.LabelerFromContext(r.Context()); ok {
			labeler.Add(semconv.HTTPRoute(pattern))
		}
		handler.ServeHTTP(w, r)
	}))
}
