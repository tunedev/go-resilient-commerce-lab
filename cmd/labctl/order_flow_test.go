package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestMergeHistoryDropsRepeatedBoundary(t *testing.T) {
	got := mergeHistory([]string{"pending", "awaiting_reconciliation"}, []string{"awaiting_reconciliation", "payment_succeeded", "confirmed"})
	want := []string{"pending", "awaiting_reconciliation", "payment_succeeded", "confirmed"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestHasParkedSaga(t *testing.T) {
	const parked = "saga_active{saga_status=\"running\",saga_step=\"await_payment\"} 1\n"
	const idle = "saga_active{saga_status=\"running\",saga_step=\"await_payment\"} 0\n"
	const other = "saga_active{saga_status=\"running\",saga_step=\"start_payment\"} 1\n"
	if !hasParkedSaga("# HELP x\n" + parked) {
		t.Error("a parked saga was not detected")
	}
	if hasParkedSaga(idle) || hasParkedSaga(other) || hasParkedSaga("") {
		t.Error("detected a parked saga where there is none")
	}
}

func TestAssertStockFailsOnErrorResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal_error"}}`))
	}))
	defer srv.Close()

	err := assertStock(context.Background(), newInventoryClient(srv.URL), "switch-2", 0, 0)
	if err == nil {
		t.Fatal("assertStock passed on a 500 response")
	}
}

func TestAssertStockPassesOnMatchingStock(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"available_quantity":0,"reserved_quantity":1}`))
	}))
	defer srv.Close()

	if err := assertStock(context.Background(), newInventoryClient(srv.URL), "switch-2", 0, 1); err != nil {
		t.Fatalf("assertStock: %v", err)
	}
}
