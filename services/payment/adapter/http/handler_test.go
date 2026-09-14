package http_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	paymenthttp "github.com/tunedev/go-resilient-commerce-lab/services/payment/adapter/http"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// fakeStore is a hand-written app.PaymentStore. Each method returns whatever
// the test configured.
type fakeStore struct {
	byKeyResult domain.Payment
	byKeyErr    error

	createErr error

	settleResult domain.Payment
	settleErr    error

	byIDResult domain.Payment
	byIDErr    error

	// id captures what GetByID passed through, so a test can prove
	// r.PathValue was populated by the mux rather than left empty.
	id string
}

func (f *fakeStore) Create(_ context.Context, _ domain.Payment) error {
	return f.createErr
}

func (f *fakeStore) Settle(_ context.Context, _ string, _ domain.Status, _ string, _ []outbox.Event) (domain.Payment, error) {
	return f.settleResult, f.settleErr
}

func (f *fakeStore) ByKey(_ context.Context, _ string) (domain.Payment, error) {
	if f.byKeyErr != nil {
		return domain.Payment{}, f.byKeyErr
	}
	return f.byKeyResult, nil
}

func (f *fakeStore) ByID(_ context.Context, id string) (domain.Payment, error) {
	f.id = id
	if f.byIDErr != nil {
		return domain.Payment{}, f.byIDErr
	}
	return f.byIDResult, nil
}

func (f *fakeStore) ClaimReconcilable(_ context.Context, _ time.Duration, _ int) ([]domain.Payment, error) {
	return nil, nil
}

func (f *fakeStore) PromoteStaleProcessing(_ context.Context, _ time.Duration, _ int, _ func(domain.Payment) (outbox.Event, error)) (int, error) {
	return 0, nil
}

// fakeCharger is a hand-written app.Charger.
type fakeCharger struct {
	result      app.ChargeResult
	err         error
	chargeCalls int
}

func (f *fakeCharger) Charge(_ context.Context, _ app.ChargeInput) (app.ChargeResult, error) {
	f.chargeCalls++
	return f.result, f.err
}

// newMux registers the real routes over store and charger, so PathValue and
// the idempotency replay path run exactly as they do in production.
func newMux(store app.PaymentStore, charger app.Charger) *http.ServeMux {
	charge := app.NewCharge(store, charger, func() string { return "pay_test" })
	handler := paymenthttp.NewHandler(charge, store)
	mux := http.NewServeMux()
	paymenthttp.Register(mux, handler)
	return mux
}

func do(mux *http.ServeMux, method, target, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

type paymentBody struct {
	PaymentID         string `json:"payment_id"`
	OrderID           string `json:"order_id"`
	Status            string `json:"status"`
	AmountMinor       int64  `json:"amount_minor"`
	Currency          string `json:"currency"`
	ProviderReference string `json:"provider_reference"`
}

func decodePayment(t *testing.T, rec *httptest.ResponseRecorder) paymentBody {
	t.Helper()
	var got paymentBody
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal %q: %v", rec.Body.String(), err)
	}
	return got
}

func errorBody(t *testing.T, rec *httptest.ResponseRecorder) (code, message string) {
	t.Helper()
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal %q: %v", rec.Body.String(), err)
	}
	return body.Error.Code, body.Error.Message
}

const validChargeBody = `{"order_id":"order_1","amount_minor":1000,"currency":"USD","payment_method_id":"pm_ok","idempotency_key":"key_1"}`

func TestPostPaymentReturns201WithTheCreatedPayment(t *testing.T) {
	store := &fakeStore{
		byKeyErr: domain.ErrPaymentNotFound,
		settleResult: domain.Payment{
			ID: "pay_test", OrderID: "order_1", Status: domain.StatusSucceeded,
			AmountMinor: 1000, Currency: "USD", ProviderReference: "ref_1",
		},
	}
	charger := &fakeCharger{result: app.ChargeResult{Reference: "ref_1", Definitive: true, Succeeded: true}}

	rec := do(newMux(store, charger), http.MethodPost, "/payments", validChargeBody)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", rec.Code, rec.Body.String())
	}
	got := decodePayment(t, rec)
	if got.PaymentID != "pay_test" || got.OrderID != "order_1" || got.Status != string(domain.StatusSucceeded) ||
		got.AmountMinor != 1000 || got.Currency != "USD" || got.ProviderReference != "ref_1" {
		t.Errorf("body = %+v", got)
	}
}

func TestPostPaymentReturns200ForAReplayedKey(t *testing.T) {
	existing := domain.Payment{ID: "pay_existing", OrderID: "order_1", Status: domain.StatusSucceeded}
	store := &fakeStore{byKeyResult: existing}
	charger := &fakeCharger{}

	rec := do(newMux(store, charger), http.MethodPost, "/payments", validChargeBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if got := decodePayment(t, rec); got.PaymentID != "pay_existing" {
		t.Errorf("payment_id = %q, want pay_existing", got.PaymentID)
	}
	if charger.chargeCalls != 0 {
		t.Errorf("charger called %d times, want 0: a replay must not charge again", charger.chargeCalls)
	}
}

// TestPostPaymentReturns201WithStatusUnknownWhenTheProviderDidNotAnswer would
// pass if the handler mapped an unknown outcome to anything but 201: a
// non-2xx here would tell a caller the request failed when a charge attempt
// may have landed.
func TestPostPaymentReturns201WithStatusUnknownWhenTheProviderDidNotAnswer(t *testing.T) {
	store := &fakeStore{
		byKeyErr:     domain.ErrPaymentNotFound,
		settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusUnknown},
	}
	charger := &fakeCharger{err: context.DeadlineExceeded}

	rec := do(newMux(store, charger), http.MethodPost, "/payments", validChargeBody)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	if got := decodePayment(t, rec); got.Status != string(domain.StatusUnknown) {
		t.Errorf("status field = %q, want unknown", got.Status)
	}
}

func TestPostPaymentReturns201WithStatusFailedOnADecline(t *testing.T) {
	store := &fakeStore{
		byKeyErr:     domain.ErrPaymentNotFound,
		settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusFailed},
	}
	charger := &fakeCharger{result: app.ChargeResult{Reference: "ref_1", Definitive: true, Succeeded: false}}

	rec := do(newMux(store, charger), http.MethodPost, "/payments", validChargeBody)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}
	if got := decodePayment(t, rec); got.Status != string(domain.StatusFailed) {
		t.Errorf("status field = %q, want failed", got.Status)
	}
}

func TestPostPaymentRejectsAnUnknownField(t *testing.T) {
	body := `{"order_id":"order_1","amount_minor":1000,"currency":"USD","payment_method_id":"pm_ok","idempotency_key":"key_1","discount":"none"}`
	rec := do(newMux(&fakeStore{}, &fakeCharger{}), http.MethodPost, "/payments", body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; the decoder must disallow unknown fields", rec.Code)
	}
	if code, _ := errorBody(t, rec); code != "invalid_request" {
		t.Errorf("code = %q, want invalid_request", code)
	}
}

// TestPostPaymentRejectsMalformedJSON asserts the decode-failure message
// specifically: an empty request also fails domain validation with a 400, so
// the status code alone cannot tell a decode failure from a validation
// failure that happened to pass decoding.
func TestPostPaymentRejectsMalformedJSON(t *testing.T) {
	rec := do(newMux(&fakeStore{}, &fakeCharger{}), http.MethodPost, "/payments", `{"order_id":`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	want := "the request body is not valid JSON"
	if _, msg := errorBody(t, rec); msg != want {
		t.Errorf("message = %q, want %q", msg, want)
	}
}

func TestGetPaymentReturnsTheStoredPayment(t *testing.T) {
	store := &fakeStore{byIDResult: domain.Payment{
		ID: "pay_1", OrderID: "order_1", Status: domain.StatusSucceeded,
		AmountMinor: 500, Currency: "USD", ProviderReference: "ref_1",
	}}

	rec := do(newMux(store, &fakeCharger{}), http.MethodGet, "/payments/pay_1", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if store.id != "pay_1" {
		t.Errorf("ByID called with id %q; PathValue did not resolve", store.id)
	}
	if got := decodePayment(t, rec); got.PaymentID != "pay_1" || got.Status != string(domain.StatusSucceeded) {
		t.Errorf("body = %+v", got)
	}
}

func TestGetPaymentReturns404ForAMiss(t *testing.T) {
	store := &fakeStore{byIDErr: domain.ErrPaymentNotFound}

	rec := do(newMux(store, &fakeCharger{}), http.MethodGet, "/payments/pay_missing", "")

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if code, _ := errorBody(t, rec); code != "payment_not_found" {
		t.Errorf("code = %q, want payment_not_found", code)
	}
}

func TestUnmappedErrorsDoNotLeak(t *testing.T) {
	store := &fakeStore{byIDErr: errors.New("connection reset by peer")}

	rec := do(newMux(store, &fakeCharger{}), http.MethodGet, "/payments/pay_1", "")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if code, _ := errorBody(t, rec); code != "internal_error" {
		t.Errorf("code = %q, want internal_error", code)
	}
	if strings.Contains(rec.Body.String(), "connection reset") {
		t.Errorf("body = %q leaks the internal error", rec.Body.String())
	}
}
