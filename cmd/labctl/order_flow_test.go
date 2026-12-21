package main

import (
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
