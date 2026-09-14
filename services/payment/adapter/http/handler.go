// Package http adapts the payment use cases to HTTP.
package http

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// Handler serves the payment endpoints.
type Handler struct {
	charge *app.Charge
	store  app.PaymentStore
}

// NewHandler builds the handler.
func NewHandler(charge *app.Charge, store app.PaymentStore) *Handler {
	return &Handler{charge: charge, store: store}
}

type chargeRequest struct {
	OrderID         string `json:"order_id"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	PaymentMethodID string `json:"payment_method_id"`
	IdempotencyKey  string `json:"idempotency_key"`
}

type paymentResponse struct {
	PaymentID         string `json:"payment_id"`
	OrderID           string `json:"order_id"`
	Status            string `json:"status"`
	AmountMinor       int64  `json:"amount_minor"`
	Currency          string `json:"currency"`
	ProviderReference string `json:"provider_reference"`
}

func paymentResponseFrom(p domain.Payment) paymentResponse {
	return paymentResponse{
		PaymentID:         p.ID,
		OrderID:           p.OrderID,
		Status:            string(p.Status),
		AmountMinor:       p.AmountMinor,
		Currency:          p.Currency,
		ProviderReference: p.ProviderReference,
	}
}

// Charge handles POST /payments. A fresh charge returns 201; a repeat
// carrying a previously used idempotency_key returns 200 with the payment
// that key already produced. The status code answers only whether this call
// created the payment, never what happened to the money: a declined card or
// an answer the provider never gave both return 201, with the outcome in the
// body's status field.
func (h *Handler) Charge(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req chargeRequest
	if err := decodeStrict(r, &req); err != nil {
		httpx.WriteError(ctx, w, http.StatusBadRequest,
			"invalid_request", "the request body is not valid JSON", nil)
		return
	}

	payment, created, err := h.charge.Execute(ctx, app.ChargeCommand{
		OrderID:         req.OrderID,
		AmountMinor:     req.AmountMinor,
		Currency:        req.Currency,
		PaymentMethodID: req.PaymentMethodID,
		IdempotencyKey:  req.IdempotencyKey,
	})
	if err != nil {
		writeDomainError(ctx, w, err)
		return
	}

	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	httpx.WriteJSON(ctx, w, status, paymentResponseFrom(payment))
}

// GetByID handles GET /payments/{id}.
func (h *Handler) GetByID(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	payment, err := h.store.ByID(ctx, r.PathValue("id"))
	if err != nil {
		writeDomainError(ctx, w, err)
		return
	}

	httpx.WriteJSON(ctx, w, http.StatusOK, paymentResponseFrom(payment))
}

// decodeStrict decodes r's JSON body into v, rejecting unknown fields.
func decodeStrict(r *http.Request, v any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	return decoder.Decode(v)
}

// writeDomainError maps a use case error to the shared error envelope. It
// never echoes an unmapped error's message, so an internal detail cannot
// leak into a response.
func writeDomainError(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrMissingOrderID),
		errors.Is(err, domain.ErrMissingCurrency),
		errors.Is(err, domain.ErrMissingPaymentMethodID),
		errors.Is(err, domain.ErrMissingIdempotencyKey),
		errors.Is(err, domain.ErrInvalidAmount):
		httpx.WriteError(ctx, w, http.StatusBadRequest, "invalid_request", err.Error(), nil)
	case errors.Is(err, domain.ErrPaymentNotFound):
		httpx.WriteError(ctx, w, http.StatusNotFound, "payment_not_found", err.Error(), nil)
	case errors.Is(err, domain.ErrIllegalTransition):
		httpx.WriteError(ctx, w, http.StatusConflict, "illegal_transition", err.Error(), nil)
	default:
		httpx.WriteError(ctx, w, http.StatusInternalServerError, "internal_error", "internal error", nil)
	}
}
