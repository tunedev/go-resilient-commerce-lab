// Package payment implements the order service's Payments port against the
// payment service's HTTP API.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

// Client implements app.Payments over HTTP.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient builds a Client bound to baseURL, with its own http.Client set to
// timeout.
func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		http: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
	}
}

type chargeRequest struct {
	OrderID         string `json:"order_id"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	PaymentMethodID string `json:"payment_method_id"`
	IdempotencyKey  string `json:"idempotency_key"`
}

type chargeResponse struct {
	Status string `json:"status"`
}

// Charge asks the payment service to take payment. A 200 or 201 is mapped by
// the body's status; any 4xx is app.ErrRejected; every other answer, an
// unrecognised status included, is a transient error.
func (c *Client) Charge(ctx context.Context, in app.ChargeRequest) (domain.Outcome, error) {
	resp, err := c.post(ctx, chargeRequest{
		OrderID:         in.OrderID,
		AmountMinor:     in.AmountMinor,
		Currency:        in.Currency,
		PaymentMethodID: in.PaymentMethodID,
		IdempotencyKey:  in.Key,
	})
	if err != nil {
		return "", fmt.Errorf("payment: charge: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		return outcomeFrom(resp)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return "", fmt.Errorf("payment: charge: status %d: %w", resp.StatusCode, app.ErrRejected)
	default:
		return "", fmt.Errorf("payment: charge: status %d", resp.StatusCode)
	}
}

func (c *Client) post(ctx context.Context, payload chargeRequest) (*http.Response, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/payments", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	return c.http.Do(req)
}

func outcomeFrom(resp *http.Response) (domain.Outcome, error) {
	var body chargeResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", fmt.Errorf("payment: charge: decode response: %w", err)
	}
	switch body.Status {
	case "succeeded":
		return domain.OutcomePaymentSucceeded, nil
	case "failed":
		return domain.OutcomePaymentFailed, nil
	case "unknown", "reconciling", "processing":
		return domain.OutcomePaymentUnknown, nil
	case "manual_review":
		return domain.OutcomePaymentManual, nil
	default:
		return "", fmt.Errorf("payment: charge: unrecognised status %q", body.Status)
	}
}
