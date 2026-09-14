package mockpay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/tunedev/go-resilient-commerce-lab/internal/httpx"
)

// Register wires the provider's three endpoints.
func (p *Provider) Register(mux *http.ServeMux) {
	httpx.Route(mux, "POST /charges", http.HandlerFunc(p.handleCharge))
	httpx.Route(mux, "GET /charges/{idempotency_key}", http.HandlerFunc(p.handleGetCharge))
	httpx.Route(mux, "GET /admin/stats/{idempotency_key}", http.HandlerFunc(p.handleStats))
}

type chargeRequest struct {
	IdempotencyKey  string `json:"idempotency_key"`
	OrderID         string `json:"order_id"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	PaymentMethodID string `json:"payment_method_id"`
}

type chargeResponse struct {
	ChargeID string `json:"charge_id"`
	Status   string `json:"status"`
}

func chargeResponseFrom(r chargeResult) chargeResponse {
	return chargeResponse{ChargeID: r.id, Status: string(r.status)}
}

// handleCharge handles POST /charges.
func (p *Provider) handleCharge(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req chargeRequest
	if err := decodeStrict(r, &req); err != nil {
		httpx.WriteError(ctx, w, http.StatusBadRequest,
			"invalid_request", "the request body is not valid JSON", nil)
		return
	}

	result, err := p.charge(ctx, req.IdempotencyKey, req.PaymentMethodID)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			// The client is already gone; there is no one left to answer.
			return
		case errors.Is(err, errUnknownPaymentMethod):
			httpx.WriteError(ctx, w, http.StatusBadRequest, "unknown_payment_method", err.Error(), nil)
		default:
			httpx.WriteError(ctx, w, http.StatusServiceUnavailable, "provider_unavailable", err.Error(), nil)
		}
		return
	}

	httpx.WriteJSON(ctx, w, http.StatusOK, chargeResponseFrom(result))
}

// handleGetCharge handles GET /charges/{idempotency_key}.
func (p *Provider) handleGetCharge(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	result, ok := p.findCharge(r.PathValue("idempotency_key"))
	if !ok {
		httpx.WriteError(ctx, w, http.StatusNotFound,
			"charge_not_found", "no charge recorded for this idempotency key", nil)
		return
	}
	httpx.WriteJSON(ctx, w, http.StatusOK, chargeResponseFrom(result))
}

type statsResponse struct {
	PostCharges int `json:"post_charges"`
}

// handleStats handles GET /admin/stats/{idempotency_key}.
func (p *Provider) handleStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	count := p.postCount(r.PathValue("idempotency_key"))
	httpx.WriteJSON(ctx, w, http.StatusOK, statsResponse{PostCharges: count})
}

// decodeStrict decodes r's JSON body into v, rejecting unknown fields.
func decodeStrict(r *http.Request, v any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	return decoder.Decode(v)
}
