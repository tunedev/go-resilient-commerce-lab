// Package inventory implements the order service's Inventory port against the
// inventory service's HTTP API.
package inventory

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
)

// Client implements app.Inventory over HTTP.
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

type reserveRequest struct {
	OrderID        string `json:"order_id"`
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	IdempotencyKey string `json:"idempotency_key"`
}

type reservationResponse struct {
	ReservationID string `json:"reservation_id"`
	Status        string `json:"status"`
}

type errorResponse struct {
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
}

// Reserve holds quantity of sku for the order. A 409 insufficient_stock, or a
// success whose reservation is no longer reserved, is app.ErrOutOfStock; any
// other 4xx is app.ErrRejected; anything else that is not a 200 or 201
// carrying a reservation id is a transient error.
func (c *Client) Reserve(ctx context.Context, orderID, sku string, quantity int, key string) (string, error) {
	resp, err := c.post(ctx, "/inventory/reservations", reserveRequest{
		OrderID: orderID, SKU: sku, Quantity: quantity, IdempotencyKey: key,
	})
	if err != nil {
		return "", fmt.Errorf("inventory: reserve: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusConflict && errorCode(resp) == "insufficient_stock" {
		return "", app.ErrOutOfStock
	}
	if err := rejectOrFail(resp); err != nil {
		return "", fmt.Errorf("inventory: reserve: %w", err)
	}

	var body reservationResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", fmt.Errorf("inventory: reserve: decode response: %w", err)
	}
	if body.ReservationID == "" {
		return "", fmt.Errorf("inventory: reserve: response has no reservation_id")
	}
	if body.Status != "reserved" {
		return "", fmt.Errorf("inventory: reserve: reservation %s is %q: %w", body.ReservationID, body.Status, app.ErrOutOfStock)
	}
	return body.ReservationID, nil
}

// Commit confirms a reservation. A 409 is app.ErrCommitRefused.
func (c *Client) Commit(ctx context.Context, reservationID string) error {
	resp, err := c.post(ctx, reservationPath(reservationID, "commit"), nil)
	if err != nil {
		return fmt.Errorf("inventory: commit: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusConflict {
		return app.ErrCommitRefused
	}
	return wrapStep("commit", rejectOrFail(resp))
}

// Release gives a reservation back. A 404 or 409 means nothing is held, which
// is the state release wants, so both return nil.
func (c *Client) Release(ctx context.Context, reservationID string) error {
	resp, err := c.post(ctx, reservationPath(reservationID, "release"), nil)
	if err != nil {
		return fmt.Errorf("inventory: release: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return wrapStep("release", rejectOrFail(resp))
}

// Extend pushes a reservation's expiry out.
func (c *Client) Extend(ctx context.Context, reservationID string) error {
	resp, err := c.post(ctx, reservationPath(reservationID, "extend"), nil)
	if err != nil {
		return fmt.Errorf("inventory: extend: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	return wrapStep("extend", rejectOrFail(resp))
}

func reservationPath(id, verb string) string {
	return "/inventory/reservations/" + url.PathEscape(id) + "/" + verb
}

func (c *Client) post(ctx context.Context, path string, payload any) (*http.Response, error) {
	var body bytes.Buffer
	if payload != nil {
		if err := json.NewEncoder(&body).Encode(payload); err != nil {
			return nil, fmt.Errorf("marshal request: %w", err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, &body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	return c.http.Do(req)
}

// rejectOrFail returns nil for 200 and 201, app.ErrRejected for any other
// 4xx, and a plain error for every other status.
func rejectOrFail(resp *http.Response) error {
	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return app.ErrRejected
	default:
		return fmt.Errorf("status %d", resp.StatusCode)
	}
}

func wrapStep(step string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("inventory: %s: %w", step, err)
}

func errorCode(resp *http.Response) string {
	var body errorResponse
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return body.Error.Code
}
