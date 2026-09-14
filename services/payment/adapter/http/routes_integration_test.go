//go:build integration

package http_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	infrapg "github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
	paymenthttp "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/http"
	paymentpg "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/provider"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/migrations"
)

// newRegisteredMux builds the real route table via Register, backed by a real
// Postgres-backed store and a real mockpay provider behind an httptest
// server, so the handlers and the Charge use case run composed exactly as
// they do in production.
func newRegisteredMux(t *testing.T) *http.ServeMux {
	t.Helper()
	ctx := context.Background()
	pool := infrapg.StartPostgres(t)
	if err := infrapg.Migrate(ctx, pool, migrations.FS()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	providerMux := http.NewServeMux()
	mockpay.New(time.Now).Register(providerMux)
	providerServer := httptest.NewServer(providerMux)
	t.Cleanup(providerServer.Close)

	store := paymentpg.NewStore(pool)
	client := provider.NewClient(providerServer.URL, time.Second)
	charge := app.NewCharge(store, client, func() string { return "pay_" + uuid.NewString() })
	handler := paymenthttp.NewHandler(charge, store)

	mux := http.NewServeMux()
	paymenthttp.Register(mux, handler)
	return mux
}

func doRequest(mux *http.ServeMux, method, target, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func paymentField(t *testing.T, rec *httptest.ResponseRecorder) paymentBody {
	t.Helper()
	var got paymentBody
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal %q: %v", rec.Body.String(), err)
	}
	return got
}

// TestRegisteredRoutesChargeAndReadBack drives a charge through the real
// mux, real Postgres and the real mockpay provider, then reads the same
// payment back through GET, proving the two routes and the store agree on
// the same record.
func TestRegisteredRoutesChargeAndReadBack(t *testing.T) {
	mux := newRegisteredMux(t)
	orderID := "order_" + uuid.NewString()
	key := "key_" + uuid.NewString()
	body := `{"order_id":"` + orderID + `","amount_minor":1500,"currency":"USD","payment_method_id":"pm_ok","idempotency_key":"` + key + `"}`

	charge := doRequest(mux, http.MethodPost, "/payments", body)
	if charge.Code != http.StatusCreated {
		t.Fatalf("charge status = %d, want 201: %s", charge.Code, charge.Body.String())
	}
	created := paymentField(t, charge)
	if created.Status != "succeeded" {
		t.Fatalf("charge status field = %q, want succeeded: %s", created.Status, charge.Body.String())
	}

	replay := doRequest(mux, http.MethodPost, "/payments", body)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200: %s", replay.Code, replay.Body.String())
	}
	if got := paymentField(t, replay); got.PaymentID != created.PaymentID {
		t.Fatalf("replay payment_id = %q, want %q", got.PaymentID, created.PaymentID)
	}

	get := doRequest(mux, http.MethodGet, "/payments/"+created.PaymentID, "")
	if get.Code != http.StatusOK {
		t.Fatalf("get status = %d, want 200: %s", get.Code, get.Body.String())
	}
	if got := paymentField(t, get); got.PaymentID != created.PaymentID || got.OrderID != orderID {
		t.Fatalf("get body = %+v, want payment_id %q and order_id %q", got, created.PaymentID, orderID)
	}
}

// TestRegisteredRoutesReturn201WithStatusUnknownOnAProviderTimeout drives a
// charge whose provider call times out, end to end through the real
// provider client's own timeout. The route must still answer 201: the
// request to record the attempt succeeded even though the money's fate did
// not.
func TestRegisteredRoutesReturn201WithStatusUnknownOnAProviderTimeout(t *testing.T) {
	mux := newRegisteredMux(t)
	orderID := "order_" + uuid.NewString()
	key := "key_" + uuid.NewString()
	body := `{"order_id":"` + orderID + `","amount_minor":1000,"currency":"USD","payment_method_id":"pm_timeout_uncharged","idempotency_key":"` + key + `"}`

	rec := doRequest(mux, http.MethodPost, "/payments", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", rec.Code, rec.Body.String())
	}
	if got := paymentField(t, rec); got.Status != "unknown" {
		t.Fatalf("status field = %q, want unknown: %s", got.Status, rec.Body.String())
	}
}

func TestRegisteredRoutesGetReturns404ForAMissingPayment(t *testing.T) {
	mux := newRegisteredMux(t)

	rec := doRequest(mux, http.MethodGet, "/payments/pay_"+uuid.NewString(), "")

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
}
