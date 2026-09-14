package http

import (
	"net/http"

	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
)

// Register wires the payment routes.
func Register(mux *http.ServeMux, h *Handler) {
	httpx.Route(mux, "POST /payments", http.HandlerFunc(h.Charge))
	httpx.Route(mux, "GET /payments/{id}", http.HandlerFunc(h.GetByID))
}
