package provider_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/provider"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
)

// newServer stands up the real mockpay provider behind an httptest.Server,
// so the client is driven against the same handler the payment service
// talks to in production, not a hand-rolled stub.
func newServer(t *testing.T) (*httptest.Server, *mockpay.Provider) {
	t.Helper()
	p := mockpay.New(time.Now)
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, p
}

func chargeInput(idempotencyKey, paymentMethodID string) app.ChargeInput {
	return app.ChargeInput{
		IdempotencyKey:  idempotencyKey,
		OrderID:         "order_1",
		AmountMinor:     1000,
		Currency:        "USD",
		PaymentMethodID: paymentMethodID,
	}
}

// TestChargeReturnsADefinitiveSuccess would pass if pm_ok's 200/succeeded
// response were mapped to anything other than Definitive true, Succeeded
// true, error nil.
func TestChargeReturnsADefinitiveSuccess(t *testing.T) {
	server, _ := newServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.Charge(context.Background(), chargeInput("key_ok", "pm_ok"))
	if err != nil {
		t.Fatalf("Charge: %v", err)
	}
	if !res.Definitive || !res.Succeeded {
		t.Errorf("res = %+v, want Definitive true, Succeeded true", res)
	}
	if res.Reference == "" {
		t.Error("Reference is empty")
	}
}

// TestChargeReturnsADefinitiveDecline would pass if a decline were treated
// as a non-answer instead of the definitive negative answer it is.
func TestChargeReturnsADefinitiveDecline(t *testing.T) {
	server, _ := newServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.Charge(context.Background(), chargeInput("key_decline", "pm_decline"))
	if err != nil {
		t.Fatalf("Charge: %v", err)
	}
	if !res.Definitive || res.Succeeded {
		t.Errorf("res = %+v, want Definitive true, Succeeded false", res)
	}
}

// TestChargeOnATimeoutReturnsAnErrorAndNoDefiniteAnswer would pass if a
// client timeout were mapped to Definitive true, which is the exact bug this
// epic exists to prevent: recording a customer as not charged on no
// evidence.
func TestChargeOnATimeoutReturnsAnErrorAndNoDefiniteAnswer(t *testing.T) {
	server, p := newServer(t)
	p.HangFor = 2 * time.Second
	client := provider.NewClient(server.URL, 100*time.Millisecond)

	res, err := client.Charge(context.Background(), chargeInput("key_timeout", "pm_timeout_charged"))
	if err == nil {
		t.Fatal("Charge: expected an error on timeout, got nil")
	}
	if res.Definitive {
		t.Errorf("res.Definitive = true, want false on a timeout")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
}

// TestChargeOnA503ReturnsAnErrorAndNoDefiniteAnswer would pass if a 503 from
// the provider were treated as a definite answer instead of a non-answer.
func TestChargeOnA503ReturnsAnErrorAndNoDefiniteAnswer(t *testing.T) {
	server, _ := newServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.Charge(context.Background(), chargeInput("key_down", "pm_down"))
	if err == nil {
		t.Fatal("Charge: expected an error on 503, got nil")
	}
	if res.Definitive {
		t.Errorf("res.Definitive = true, want false on a 503")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
}

// TestChargeByKeyFindsAChargeThatLanded and
// TestChargeByKeyReturnsNotFoundWhenNothingLanded are the twin the epic
// turns on: pm_timeout_charged and pm_timeout_uncharged send the payment
// service an identical timeout, and only ChargeByKey can tell them apart.

// TestChargeByKeyFindsAChargeThatLanded would pass if the query failed to
// find a charge that the provider recorded before the client's timeout
// fired, leaving a landed charge misreported as unknown forever.
func TestChargeByKeyFindsAChargeThatLanded(t *testing.T) {
	server, p := newServer(t)
	p.HangFor = 2 * time.Second
	client := provider.NewClient(server.URL, 100*time.Millisecond)

	_, err := client.Charge(context.Background(), chargeInput("key_timeout_charged", "pm_timeout_charged"))
	if err == nil {
		t.Fatal("Charge: expected a timeout error, got nil")
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	res, err := queryClient.ChargeByKey(context.Background(), "key_timeout_charged")
	if err != nil {
		t.Fatalf("ChargeByKey: %v", err)
	}
	if !res.Definitive || !res.Succeeded {
		t.Errorf("res = %+v, want Definitive true, Succeeded true", res)
	}
}

// TestChargeByKeyReturnsNotFoundWhenNothingLanded would pass if the query
// reported anything other than app.ErrChargeNotFound for a key the provider
// never recorded, which would make the reconciler treat "definitely never
// charged" the same as "still do not know".
func TestChargeByKeyReturnsNotFoundWhenNothingLanded(t *testing.T) {
	server, p := newServer(t)
	p.HangFor = 2 * time.Second
	client := provider.NewClient(server.URL, 100*time.Millisecond)

	_, err := client.Charge(context.Background(), chargeInput("key_timeout_uncharged", "pm_timeout_uncharged"))
	if err == nil {
		t.Fatal("Charge: expected a timeout error, got nil")
	}

	queryClient := provider.NewClient(server.URL, time.Second)
	_, err = queryClient.ChargeByKey(context.Background(), "key_timeout_uncharged")
	if !errors.Is(err, app.ErrChargeNotFound) {
		t.Errorf("err = %v, want app.ErrChargeNotFound", err)
	}
}
