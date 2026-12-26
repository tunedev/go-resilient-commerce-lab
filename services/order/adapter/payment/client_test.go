package payment_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/payment"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

func statusBody(status string) string {
	return `{"payment_id":"p-1","status":"` + status + `"}`
}

func charge(c *payment.Client) (domain.Outcome, error) {
	return c.Charge(context.Background(), app.ChargeRequest{
		OrderID: "ord-1", Currency: "USD", PaymentMethodID: "pm-1",
		Key: "saga:charge", AmountMinor: 4200,
	})
}

func TestChargeMapsResponses(t *testing.T) {
	rows := []struct {
		name    string
		status  int
		body    string
		want    domain.Outcome
		wantErr error
		wantAny bool
	}{
		{name: "201 succeeded", status: 201, body: statusBody("succeeded"), want: domain.OutcomePaymentSucceeded},
		{name: "200 replay succeeded", status: 200, body: statusBody("succeeded"), want: domain.OutcomePaymentSucceeded},
		{name: "201 failed", status: 201, body: statusBody("failed"), want: domain.OutcomePaymentFailed},
		{name: "201 unknown", status: 201, body: statusBody("unknown"), want: domain.OutcomePaymentUnknown},
		{name: "200 reconciling", status: 200, body: statusBody("reconciling"), want: domain.OutcomePaymentUnknown},
		{name: "200 processing", status: 200, body: statusBody("processing"), want: domain.OutcomePaymentUnknown},
		{name: "200 manual review", status: 200, body: statusBody("manual_review"), want: domain.OutcomePaymentManual},
		{name: "200 unrecognised status", status: 200, body: statusBody("refunded"), wantAny: true},
		{name: "200 bad body", status: 200, body: `not json`, wantAny: true},
		{name: "409", status: 409, body: `{}`, wantErr: app.ErrRejected},
		{name: "400", status: 400, body: `{}`, wantErr: app.ErrRejected},
		{name: "404", status: 404, body: `{}`, wantErr: app.ErrRejected},
		{name: "500", status: 500, body: `{}`, wantAny: true},
		{name: "503", status: 503, body: `{}`, wantAny: true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(r.status)
				_, _ = w.Write([]byte(r.body))
			}))
			defer srv.Close()

			got, err := charge(payment.NewClient(srv.URL, time.Second))

			switch {
			case r.wantAny:
				if err == nil || errors.Is(err, app.ErrRejected) {
					t.Fatalf("want a transient error, got %v", err)
				}
			case r.wantErr != nil:
				if !errors.Is(err, r.wantErr) {
					t.Fatalf("want %v, got %v", r.wantErr, err)
				}
			default:
				if err != nil || got != r.want {
					t.Fatalf("want %s, got %s, %v", r.want, got, err)
				}
			}
		})
	}
}

func TestChargeSendsRequest(t *testing.T) {
	var method, path string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(201)
		_, _ = w.Write([]byte(statusBody("succeeded")))
	}))
	defer srv.Close()

	if _, err := charge(payment.NewClient(srv.URL, time.Second)); err != nil {
		t.Fatal(err)
	}

	if method != "POST" || path != "/payments" {
		t.Fatalf("sent %s %s", method, path)
	}
	want := map[string]any{
		"order_id": "ord-1", "currency": "USD", "payment_method_id": "pm-1",
		"idempotency_key": "saga:charge", "amount_minor": float64(4200),
	}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body %s = %v, want %v", k, body[k], v)
		}
	}
}

func TestChargeTimeoutIsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()

	_, err := charge(payment.NewClient(srv.URL, 50*time.Millisecond))

	if err == nil || errors.Is(err, app.ErrRejected) {
		t.Fatalf("want a transient error, got %v", err)
	}
}
