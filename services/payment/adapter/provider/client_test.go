package provider_test

import (
	"context"
	"encoding/json"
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
	p := mockpay.New()
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, p
}

// fakeProviderHandler serves the outcomes mockpay deliberately never
// produces - an unparseable body, or valid JSON carrying a status the client
// does not recognise - keyed by idempotency_key for POST and by path for
// GET, so one server covers every error-path test below.
func fakeProviderHandler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/charges":
			var req struct {
				IdempotencyKey string `json:"idempotency_key"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("fake provider: decode request: %v", err)
				return
			}
			switch req.IdempotencyKey {
			case "key_bad_json":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("{not valid json"))
			case "key_unknown_status":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"charge_id":"ch_should_not_leak","status":"pending"}`))
			default:
				t.Errorf("fake provider: unexpected idempotency_key %q", req.IdempotencyKey)
			}
		case r.Method == http.MethodGet && r.URL.Path == "/charges/key_bad_json":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{not valid json"))
		case r.Method == http.MethodGet && r.URL.Path == "/charges/key_server_error":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			t.Errorf("fake provider: unexpected request %s %s", r.Method, r.URL.Path)
		}
	}
}

func newFakeServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(fakeProviderHandler(t))
	t.Cleanup(server.Close)
	return server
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

// TestChargeReturnsADefinitiveSuccess catches pm_ok's 200/succeeded response
// mapped to anything other than Definitive true, Succeeded true, error nil.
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

// TestChargeReturnsADefinitiveDecline catches a decline treated as a
// non-answer instead of the definitive negative answer it is.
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

// TestChargeOnATimeoutReturnsAnErrorAndNoDefiniteAnswer catches a client
// timeout mapped to Definitive true, which is the exact bug this epic
// exists to prevent: recording a customer as not charged on no evidence.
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

// TestChargeOnA503ReturnsAnErrorAndNoDefiniteAnswer catches a 503 from the
// provider treated as a definite answer instead of a non-answer.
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

// TestChargeByKeyFindsAChargeThatLanded catches a query that fails to find a
// charge that the provider recorded before the client's timeout fired,
// leaving a landed charge misreported as unknown forever.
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

// TestChargeByKeyReturnsNotFoundWhenNothingLanded catches a query reporting
// anything other than app.ErrChargeNotFound for a key the provider never
// recorded, which would make the reconciler treat "definitely never charged"
// the same as "still do not know".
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

// TestChargeByKeyFindsAKeyNeedingEscaping catches a client that interpolates
// the key into the URL path raw instead of escaping it: Charge sends the key
// in a JSON body, so a key such as "ord_1/attempt_1" reaches the provider
// intact, but the same key spliced unescaped into ChargeByKey's path never
// matches the route the charge was recorded under, so the provider answers
// 404 for a charge that landed and the payment settles failed.
func TestChargeByKeyFindsAKeyNeedingEscaping(t *testing.T) {
	keys := []string{
		"ord_1/attempt_1",
		"ord_1#attempt_1",
		"ord_1?attempt_1",
		"ord_1%attempt_1",
		"ord_1 attempt_1",
		"ord_1%2Fattempt_1",
		"ord/../etc",
		"plain",
	}

	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			server, _ := newServer(t)
			client := provider.NewClient(server.URL, time.Second)

			if _, err := client.Charge(context.Background(), chargeInput(key, "pm_ok")); err != nil {
				t.Fatalf("Charge: %v", err)
			}

			res, err := client.ChargeByKey(context.Background(), key)
			if err != nil {
				t.Fatalf("ChargeByKey: %v", err)
			}
			if !res.Definitive || !res.Succeeded {
				t.Errorf("res = %+v, want Definitive true, Succeeded true", res)
			}
		})
	}
}

// TestChargeOnAnUnparseableBodyReturnsAnErrorAndTheZeroResult catches a 200
// whose body fails to decode returning anything other than the zero
// ChargeResult - mockpay never sends this, so it is exercised with a fake
// server instead.
func TestChargeOnAnUnparseableBodyReturnsAnErrorAndTheZeroResult(t *testing.T) {
	server := newFakeServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.Charge(context.Background(), chargeInput("key_bad_json", "pm_ok"))
	if err == nil {
		t.Fatal("Charge: expected an error on an unparseable body, got nil")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
}

// TestChargeOnAnUnrecognizedStatusReturnsAnErrorAndTheZeroResult catches a
// 200 carrying a status the client does not recognise leaking the partially
// decoded charge_id through Reference instead of returning the zero
// ChargeResult. That leak is the exact defect app/charge.go:103 cannot
// tolerate: it reads result.Reference unconditionally when settling.
func TestChargeOnAnUnrecognizedStatusReturnsAnErrorAndTheZeroResult(t *testing.T) {
	server := newFakeServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.Charge(context.Background(), chargeInput("key_unknown_status", "pm_ok"))
	if err == nil {
		t.Fatal("Charge: expected an error on an unrecognized status, got nil")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
	if res.Reference != "" {
		t.Errorf("res.Reference = %q, want empty - the decoded charge_id must not leak", res.Reference)
	}
}

// TestChargeByKeyOnANon404ErrorStatusReturnsAnErrorAndTheZeroResult catches a
// status other than 200 or 404 mapped to app.ErrChargeNotFound instead of a
// plain error, which would make the reconciler treat "the provider is
// failing" as "definitely never charged".
func TestChargeByKeyOnANon404ErrorStatusReturnsAnErrorAndTheZeroResult(t *testing.T) {
	server := newFakeServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.ChargeByKey(context.Background(), "key_server_error")
	if err == nil {
		t.Fatal("ChargeByKey: expected an error on a 500, got nil")
	}
	if errors.Is(err, app.ErrChargeNotFound) {
		t.Error("err wraps app.ErrChargeNotFound, want a plain error for a non-404 status")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
}

// TestChargeByKeyOnAnUnparseableBodyReturnsAnErrorAndTheZeroResult catches a
// 200 whose body fails to decode returning anything other than the zero
// ChargeResult.
func TestChargeByKeyOnAnUnparseableBodyReturnsAnErrorAndTheZeroResult(t *testing.T) {
	server := newFakeServer(t)
	client := provider.NewClient(server.URL, time.Second)

	res, err := client.ChargeByKey(context.Background(), "key_bad_json")
	if err == nil {
		t.Fatal("ChargeByKey: expected an error on an unparseable body, got nil")
	}
	if res != (app.ChargeResult{}) {
		t.Errorf("res = %+v, want the zero value on error", res)
	}
}
