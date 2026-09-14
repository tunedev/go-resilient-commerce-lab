// Package provider implements the payment service's Charger and
// ChargeQuerier ports against the provider's HTTP API.
package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
)

// Client implements app.Charger and app.ChargeQuerier over HTTP.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient builds a Client bound to baseURL, with its own http.Client set
// to timeout rather than sharing http.DefaultClient.
func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		http:    &http.Client{Timeout: timeout},
	}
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

// Charge asks the provider to take payment for in. Only a 200 response
// carrying status succeeded or declined is a definitive answer; any other
// outcome - an unparseable body, a non-200 status, a timeout or a transport
// error - returns the zero app.ChargeResult and a non-nil error.
func (c *Client) Charge(ctx context.Context, in app.ChargeInput) (app.ChargeResult, error) {
	payload, err := json.Marshal(chargeRequest{
		IdempotencyKey:  in.IdempotencyKey,
		OrderID:         in.OrderID,
		AmountMinor:     in.AmountMinor,
		Currency:        in.Currency,
		PaymentMethodID: in.PaymentMethodID,
	})
	if err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: marshal charge request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/charges", bytes.NewReader(payload))
	if err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: build charge request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: charge request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return app.ChargeResult{}, fmt.Errorf("payment provider: charge request: status %d", resp.StatusCode)
	}

	var body chargeResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: decode charge response: %w", err)
	}

	return chargeResultFrom(body)
}

// ChargeByKey asks the provider for the charge recorded under key. A 404
// maps to app.ErrChargeNotFound. Any other non-200 outcome - an unparseable
// body, a different status, a timeout or a transport error - is an error the
// caller cannot tell apart from "still do not know".
func (c *Client) ChargeByKey(ctx context.Context, key string) (app.ChargeResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/charges/"+url.PathEscape(key), nil)
	if err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: build charge query: %w", err)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: charge query: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return app.ChargeResult{}, app.ErrChargeNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return app.ChargeResult{}, fmt.Errorf("payment provider: charge query: status %d", resp.StatusCode)
	}

	var body chargeResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return app.ChargeResult{}, fmt.Errorf("payment provider: decode charge query response: %w", err)
	}

	return chargeResultFrom(body)
}

// chargeResultFrom maps a 200 response body to a definitive ChargeResult.
// Only succeeded and declined are the provider's own verdict; any other
// status is not a value this provider is documented to send, so it is
// treated as a non-answer rather than guessed at.
func chargeResultFrom(body chargeResponse) (app.ChargeResult, error) {
	switch body.Status {
	case "succeeded":
		return app.ChargeResult{Reference: body.ChargeID, Definitive: true, Succeeded: true}, nil
	case "declined":
		return app.ChargeResult{Reference: body.ChargeID, Definitive: true, Succeeded: false}, nil
	default:
		return app.ChargeResult{}, fmt.Errorf("payment provider: unrecognized charge status %q", body.Status)
	}
}
