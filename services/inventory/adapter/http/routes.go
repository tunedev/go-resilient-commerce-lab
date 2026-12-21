package http

import (
	"net/http"

	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
)

// Register wires the inventory routes. There is no idempotency middleware
// here. Reserve deduplicates through the idempotency_key column. Commit and
// release return 200 when the reservation is already in their target state,
// without touching stock again. Extend never moves an expiry earlier, and the
// item endpoints are a read and an absolute write.
func Register(mux *http.ServeMux, h *Handler) {
	httpx.Route(mux, "GET /inventory/items/{sku}", http.HandlerFunc(h.GetItem))
	httpx.Route(mux, "PUT /inventory/items/{sku}", http.HandlerFunc(h.SetStock))
	httpx.Route(mux, "POST /inventory/reservations", http.HandlerFunc(h.Reserve))
	httpx.Route(mux, "POST /inventory/reservations/{id}/commit", http.HandlerFunc(h.Commit))
	httpx.Route(mux, "POST /inventory/reservations/{id}/release", http.HandlerFunc(h.Release))
	httpx.Route(mux, "POST /inventory/reservations/{id}/extend", http.HandlerFunc(h.Extend))
}
