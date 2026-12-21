package inventory_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/inventory"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
)

const reservationBody = `{"reservation_id":"res-1","status":"reserved"}`
const stockBody = `{"error":{"code":"insufficient_stock","message":"no"}}`
const otherBody = `{"error":{"code":"illegal_transition","message":"no"}}`

type call func(c *inventory.Client) (string, error)

var (
	reserve call = func(c *inventory.Client) (string, error) {
		return c.Reserve(context.Background(), "ord-1", "sku-1", 2, "saga:reserve:sku-1")
	}
	commit call = func(c *inventory.Client) (string, error) {
		return "", c.Commit(context.Background(), "res/1")
	}
	release call = func(c *inventory.Client) (string, error) {
		return "", c.Release(context.Background(), "res/1")
	}
	extend call = func(c *inventory.Client) (string, error) {
		return "", c.Extend(context.Background(), "res/1")
	}
)

type row struct {
	name    string
	call    call
	status  int
	body    string
	wantID  string
	wantErr error // nil means success
	wantAny bool  // any non-nil error that is none of the sentinels
}

func TestClientMapsResponses(t *testing.T) {
	rows := []row{
		{name: "reserve 201", call: reserve, status: 201, body: reservationBody, wantID: "res-1"},
		{name: "reserve 200 replay", call: reserve, status: 200, body: reservationBody, wantID: "res-1"},
		{name: "reserve 200 replay expired", call: reserve, status: 200, body: `{"reservation_id":"res-1","status":"expired"}`, wantErr: app.ErrOutOfStock},
		{name: "reserve 409 insufficient stock", call: reserve, status: 409, body: stockBody, wantErr: app.ErrOutOfStock},
		{name: "reserve 409 other", call: reserve, status: 409, body: otherBody, wantErr: app.ErrRejected},
		{name: "reserve 400", call: reserve, status: 400, body: otherBody, wantErr: app.ErrRejected},
		{name: "reserve 500", call: reserve, status: 500, body: otherBody, wantAny: true},
		{name: "reserve bad body", call: reserve, status: 201, body: `not json`, wantAny: true},
		{name: "reserve empty id", call: reserve, status: 201, body: `{}`, wantAny: true},

		{name: "commit 200", call: commit, status: 200, body: reservationBody},
		{name: "commit 409", call: commit, status: 409, body: otherBody, wantErr: app.ErrCommitRefused},
		{name: "commit 404", call: commit, status: 404, body: otherBody, wantErr: app.ErrRejected},
		{name: "commit 400", call: commit, status: 400, body: otherBody, wantErr: app.ErrRejected},
		{name: "commit 503", call: commit, status: 503, body: otherBody, wantAny: true},

		{name: "release 200", call: release, status: 200, body: reservationBody},
		{name: "release 409", call: release, status: 409, body: otherBody},
		{name: "release 404", call: release, status: 404, body: otherBody},
		{name: "release 400", call: release, status: 400, body: otherBody, wantErr: app.ErrRejected},
		{name: "release 500", call: release, status: 500, body: otherBody, wantAny: true},

		{name: "extend 200", call: extend, status: 200, body: reservationBody},
		{name: "extend 409", call: extend, status: 409, body: otherBody, wantErr: app.ErrRejected},
		{name: "extend 404", call: extend, status: 404, body: otherBody, wantErr: app.ErrRejected},
		{name: "extend 500", call: extend, status: 500, body: otherBody, wantAny: true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(r.status)
				_, _ = w.Write([]byte(r.body))
			}))
			defer srv.Close()

			id, err := r.call(inventory.NewClient(srv.URL, time.Second))

			assertOutcome(t, r, id, err)
		})
	}
}

func assertOutcome(t *testing.T, r row, id string, err error) {
	t.Helper()
	switch {
	case r.wantAny:
		if err == nil || errors.Is(err, app.ErrOutOfStock) || errors.Is(err, app.ErrCommitRefused) || errors.Is(err, app.ErrRejected) {
			t.Fatalf("want a transient error, got %v", err)
		}
	case r.wantErr != nil:
		if !errors.Is(err, r.wantErr) {
			t.Fatalf("want %v, got %v", r.wantErr, err)
		}
	default:
		if err != nil || id != r.wantID {
			t.Fatalf("want id %q and nil error, got %q, %v", r.wantID, id, err)
		}
	}
}

func TestClientSendsPathsAndBody(t *testing.T) {
	var method, path, rawPath string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, rawPath = r.Method, r.URL.Path, r.URL.EscapedPath()
		body = nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(reservationBody))
	}))
	defer srv.Close()
	c := inventory.NewClient(srv.URL, time.Second)

	if _, err := reserve(c); err != nil {
		t.Fatal(err)
	}
	if method != "POST" || path != "/inventory/reservations" {
		t.Fatalf("reserve sent %s %s", method, path)
	}
	want := map[string]any{"order_id": "ord-1", "sku": "sku-1", "quantity": float64(2), "idempotency_key": "saga:reserve:sku-1"}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("reserve body %s = %v, want %v", k, body[k], v)
		}
	}

	for name, step := range map[string]struct {
		call call
		verb string
	}{"commit": {commit, "commit"}, "release": {release, "release"}, "extend": {extend, "extend"}} {
		if _, err := step.call(c); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if method != "POST" || rawPath != "/inventory/reservations/res%2F1/"+step.verb {
			t.Fatalf("%s sent %s %s", name, method, rawPath)
		}
	}
}

func TestClientTimeoutIsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()

	_, err := reserve(inventory.NewClient(srv.URL, 50*time.Millisecond))

	if err == nil || errors.Is(err, app.ErrRejected) || errors.Is(err, app.ErrOutOfStock) {
		t.Fatalf("want a transient error, got %v", err)
	}
}
