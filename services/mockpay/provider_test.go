package mockpay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/mockpay"
)

// newServer registers the real routes on a real ServeMux behind an
// httptest.Server, so every test drives the provider exactly as a client
// would rather than calling a handler function directly.
func newServer(t *testing.T) (*httptest.Server, *mockpay.Provider) {
	t.Helper()
	p := mockpay.New()
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, p
}

func chargeBody(idempotencyKey, paymentMethodID string) []byte {
	body, _ := json.Marshal(map[string]any{
		"idempotency_key":   idempotencyKey,
		"order_id":          "order_1",
		"amount_minor":      1000,
		"currency":          "USD",
		"payment_method_id": paymentMethodID,
	})
	return body
}

func postCharge(client *http.Client, url, idempotencyKey, paymentMethodID string) (*http.Response, error) {
	return client.Post(url+"/charges", "application/json", bytes.NewReader(chargeBody(idempotencyKey, paymentMethodID)))
}

type chargeResponse struct {
	ChargeID string `json:"charge_id"`
	Status   string `json:"status"`
}

func decodeCharge(t *testing.T, resp *http.Response) chargeResponse {
	t.Helper()
	defer closeBody(t, resp)
	var got chargeResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return got
}

func getCharge(client *http.Client, url, idempotencyKey string) (*http.Response, error) {
	return client.Get(url + "/charges/" + idempotencyKey)
}

// closeBody closes resp's body, tolerating a nil resp so a caller can pass
// through the result of a request that failed before receiving one.
func closeBody(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp == nil {
		return
	}
	if err := resp.Body.Close(); err != nil {
		t.Logf("close response body: %v", err)
	}
}

// TestChargeOKRecordsAndSucceeds catches pm_ok returning a status other than
// succeeded, or a charge it recorded that is not later readable through
// GET /charges/{key}.
func TestChargeOKRecordsAndSucceeds(t *testing.T) {
	server, _ := newServer(t)

	resp, err := postCharge(server.Client(), server.URL, "key_ok", "pm_ok")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	got := decodeCharge(t, resp)
	if got.Status != "succeeded" {
		t.Errorf("status = %q, want succeeded", got.Status)
	}
	if got.ChargeID == "" {
		t.Error("charge_id is empty")
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_ok")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d, want 200", getResp.StatusCode)
	}
	found := decodeCharge(t, getResp)
	if found.ChargeID != got.ChargeID || found.Status != "succeeded" {
		t.Errorf("found = %+v, want charge_id %q and status succeeded", found, got.ChargeID)
	}
}

// TestDeclineRecordsNothing catches a decline that still leaves a charge
// behind for the reconciler to find.
func TestDeclineRecordsNothing(t *testing.T) {
	server, _ := newServer(t)

	resp, err := postCharge(server.Client(), server.URL, "key_decline", "pm_decline")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	got := decodeCharge(t, resp)
	if got.Status != "declined" {
		t.Errorf("status = %q, want declined", got.Status)
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_decline")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusNotFound {
		t.Fatalf("get status = %d, want 404", getResp.StatusCode)
	}
}

// TestTimeoutChargedRecordsBeforeHanging is the epic's central fixture: the
// client gives up long before the handler responds, yet the charge already
// exists because recording happens before the sleep. It catches a handler
// that sleeps first and records second, because then the charge would not
// exist yet when the client's timeout fires.
func TestTimeoutChargedRecordsBeforeHanging(t *testing.T) {
	server, provider := newServer(t)
	provider.HangFor = 2 * time.Second

	client := &http.Client{Timeout: 100 * time.Millisecond}
	resp, err := postCharge(client, server.URL, "key_timeout_charged", "pm_timeout_charged")
	closeBody(t, resp)
	if err == nil {
		t.Fatal("POST /charges: expected a client timeout, got nil error")
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_timeout_charged")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d, want 200", getResp.StatusCode)
	}
	found := decodeCharge(t, getResp)
	if found.Status != "succeeded" {
		t.Errorf("status = %q, want succeeded", found.Status)
	}
}

// TestTimeoutUnchargedRecordsNothing catches pm_timeout_uncharged leaving a
// charge behind despite the client never seeing a response.
func TestTimeoutUnchargedRecordsNothing(t *testing.T) {
	server, provider := newServer(t)
	provider.HangFor = 2 * time.Second

	client := &http.Client{Timeout: 100 * time.Millisecond}
	resp, err := postCharge(client, server.URL, "key_timeout_uncharged", "pm_timeout_uncharged")
	closeBody(t, resp)
	if err == nil {
		t.Fatal("POST /charges: expected a client timeout, got nil error")
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_timeout_uncharged")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusNotFound {
		t.Fatalf("get status = %d, want 404", getResp.StatusCode)
	}
}

// TestTimeoutUnchargedRespondsWithProviderUnavailable observes the response
// pm_timeout_uncharged actually sends once HangFor elapses, rather than only
// inferring its behaviour from the absence of a recorded charge. It catches
// that branch answering 200 succeeded while still recording nothing,
// which is exactly the self-contradiction this mode exists to rule out.
func TestTimeoutUnchargedRespondsWithProviderUnavailable(t *testing.T) {
	server, provider := newServer(t)
	provider.HangFor = 50 * time.Millisecond

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := postCharge(client, server.URL, "key_timeout_uncharged_response", "pm_timeout_uncharged")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}

	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body.Error.Code != "provider_unavailable" {
		t.Errorf("error code = %q, want provider_unavailable", body.Error.Code)
	}
}

// TestDownReturns503 catches pm_down returning a success or recording a
// charge instead of failing immediately.
func TestDownReturns503(t *testing.T) {
	server, _ := newServer(t)

	resp, err := postCharge(server.Client(), server.URL, "key_down", "pm_down")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
}

// TestSlowSucceedsAfterSlowFor catches pm_slow_3s failing to record, or
// failing to eventually succeed once SlowFor elapses.
func TestSlowSucceedsAfterSlowFor(t *testing.T) {
	server, provider := newServer(t)
	provider.SlowFor = 50 * time.Millisecond

	resp, err := postCharge(server.Client(), server.URL, "key_slow", "pm_slow_3s")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	got := decodeCharge(t, resp)
	if got.Status != "succeeded" {
		t.Errorf("status = %q, want succeeded", got.Status)
	}
}

// TestUnknownPaymentMethodIsRejected catches an unrecognised
// payment_method_id accepted instead of rejected.
func TestUnknownPaymentMethodIsRejected(t *testing.T) {
	server, _ := newServer(t)

	resp, err := postCharge(server.Client(), server.URL, "key_unknown", "pm_does_not_exist")
	if err != nil {
		t.Fatalf("POST /charges: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
}

// TestChargingTwiceUnderOneKeyRecordsOneCharge catches a repeat POST under
// one idempotency key minting a second charge_id, or admin stats failing to
// count both attempts.
func TestChargingTwiceUnderOneKeyRecordsOneCharge(t *testing.T) {
	server, _ := newServer(t)

	first, err := postCharge(server.Client(), server.URL, "key_twice", "pm_ok")
	if err != nil {
		t.Fatalf("first POST: %v", err)
	}
	defer closeBody(t, first)
	firstGot := decodeCharge(t, first)

	second, err := postCharge(server.Client(), server.URL, "key_twice", "pm_ok")
	if err != nil {
		t.Fatalf("second POST: %v", err)
	}
	defer closeBody(t, second)
	secondGot := decodeCharge(t, second)

	if secondGot.ChargeID != firstGot.ChargeID {
		t.Errorf("charge_id changed between calls: %q vs %q", firstGot.ChargeID, secondGot.ChargeID)
	}

	statsResp, err := server.Client().Get(server.URL + "/admin/stats/key_twice")
	if err != nil {
		t.Fatalf("GET /admin/stats: %v", err)
	}
	defer closeBody(t, statsResp)
	var stats struct {
		PostCharges int `json:"post_charges"`
	}
	if err := json.NewDecoder(statsResp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.PostCharges != 2 {
		t.Errorf("post_charges = %d, want 2", stats.PostCharges)
	}
}

// TestDecliningTwiceUnderOneKeyRecordsOneDecline catches a repeat POST under
// one idempotency key minting a second charge_id for a decline, and would
// also catch a fix that stops GET /charges/{key} from 404ing on a declined
// key.
func TestDecliningTwiceUnderOneKeyRecordsOneDecline(t *testing.T) {
	server, _ := newServer(t)

	first, err := postCharge(server.Client(), server.URL, "key_decline_twice", "pm_decline")
	if err != nil {
		t.Fatalf("first POST: %v", err)
	}
	defer closeBody(t, first)
	firstGot := decodeCharge(t, first)

	second, err := postCharge(server.Client(), server.URL, "key_decline_twice", "pm_decline")
	if err != nil {
		t.Fatalf("second POST: %v", err)
	}
	defer closeBody(t, second)
	secondGot := decodeCharge(t, second)

	if secondGot.ChargeID != firstGot.ChargeID {
		t.Errorf("charge_id changed between calls: %q vs %q", firstGot.ChargeID, secondGot.ChargeID)
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_decline_twice")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusNotFound {
		t.Fatalf("get status = %d, want 404: a decline took no money", getResp.StatusCode)
	}
}

// TestCancellingAHangingChargeKeepsTheCharge catches a charge that gets
// rolled back when the request context is cancelled while pm_timeout_charged
// is sleeping.
func TestCancellingAHangingChargeKeepsTheCharge(t *testing.T) {
	server, provider := newServer(t)
	provider.HangFor = 2 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/charges",
		bytes.NewReader(chargeBody("key_cancel", "pm_timeout_charged")))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	done := make(chan error, 1)
	go func() {
		resp, err := server.Client().Do(req)
		closeBody(t, resp)
		done <- err
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	if err := <-done; err == nil {
		t.Fatal("POST /charges: expected a client-side cancellation error, got nil")
	}

	getResp, err := getCharge(server.Client(), server.URL, "key_cancel")
	if err != nil {
		t.Fatalf("GET /charges: %v", err)
	}
	defer closeBody(t, getResp)
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d, want 200", getResp.StatusCode)
	}
	found := decodeCharge(t, getResp)
	if found.Status != "succeeded" {
		t.Errorf("status = %q, want succeeded", found.Status)
	}
}
