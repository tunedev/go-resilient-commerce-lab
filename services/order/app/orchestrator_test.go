package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

var errNetwork = errors.New("connection reset")

// sagaFake holds one order and its saga and applies every record to both.
type sagaFake struct {
	order     domain.Order
	saga      domain.Saga
	events    []outbox.Event
	recordErr func(before domain.Saga, t domain.Transition) error
}

func (f *sagaFake) ClaimDue(context.Context, time.Duration, int) ([]domain.Saga, error) {
	return nil, nil
}

func (f *sagaFake) Record(_ context.Context, before domain.Saga, t domain.Transition, events []outbox.Event) (domain.Saga, error) {
	if f.recordErr != nil {
		if err := f.recordErr(before, t); err != nil {
			return domain.Saga{}, err
		}
	}
	if before.Version != f.saga.Version {
		return domain.Saga{}, app.ErrSagaSuperseded
	}
	if t.OrderTo != "" {
		if err := f.order.TransitionTo(t.OrderTo); err != nil {
			return domain.Saga{}, err
		}
	}
	f.saga = t.Saga
	f.saga.Version = before.Version + 1
	f.events = append(f.events, events...)
	return f.saga, nil
}

func (f *sagaFake) GetOrder(_ context.Context, id string) (domain.Order, error) {
	if f.order.ID != id {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	return f.order, nil
}

type fakeInventory struct {
	reserveKeys           []string
	reserveErr            map[string]error
	commitErr, releaseErr error
	extendErr             error
	commits, releases     []string
	extends               map[string]int
}

func (f *fakeInventory) Reserve(_ context.Context, _, sku string, _ int, key string) (string, error) {
	f.reserveKeys = append(f.reserveKeys, key)
	if err := f.reserveErr[sku]; err != nil {
		return "", err
	}
	return "res_" + sku, nil
}

func (f *fakeInventory) Commit(_ context.Context, id string) error {
	f.commits = append(f.commits, id)
	return f.commitErr
}

func (f *fakeInventory) Release(_ context.Context, id string) error {
	f.releases = append(f.releases, id)
	return f.releaseErr
}

func (f *fakeInventory) Extend(_ context.Context, id string) error {
	if f.extends == nil {
		f.extends = map[string]int{}
	}
	f.extends[id]++
	return f.extendErr
}

type answer struct {
	outcome domain.Outcome
	err     error
}

// fakePayments returns its answers in order and repeats the last one.
type fakePayments struct {
	answers  []answer
	requests []app.ChargeRequest
	observe  func()
}

func (f *fakePayments) Charge(_ context.Context, req app.ChargeRequest) (domain.Outcome, error) {
	if f.observe != nil {
		f.observe()
	}
	f.requests = append(f.requests, req)
	a := f.answers[min(len(f.requests), len(f.answers))-1]
	return a.outcome, a.err
}

var testPolicy = domain.RetryPolicy{MaxRetries: 3, BaseBackoff: time.Second, MaxBackoff: time.Minute, PollInterval: time.Minute}

func newSagaFake() *sagaFake {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	return &sagaFake{
		order: domain.Order{
			ID: "ord_1", Status: domain.StatusPending, TotalAmount: 200000, Currency: "NGN", PaymentMethodID: "pm_ok",
			Items: []domain.Item{{SKU: "a", Quantity: 1, UnitPrice: 50000}, {SKU: "b", Quantity: 3, UnitPrice: 50000}},
		},
		saga: domain.NewSaga("saga_1", "ord_1", now),
	}
}

func newOrchestrator(store *sagaFake, inv *fakeInventory, pay *fakePayments) *app.Orchestrator {
	now := func() time.Time { return time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC) }
	return app.NewOrchestrator(store, store, inv, pay, testPolicy, now, slog.New(slog.DiscardHandler))
}

// runToEnd steps the saga until it is no longer running.
func runToEnd(t *testing.T, o *app.Orchestrator, store *sagaFake) {
	t.Helper()
	for range 50 {
		if store.saga.Status != domain.SagaRunning {
			return
		}
		if err := o.Step(context.Background(), store.saga); err != nil {
			t.Fatalf("Step at %s: %v", store.saga.Step, err)
		}
	}
	t.Fatalf("saga still running at %s", store.saga.Step)
}

func eventTypes(events []outbox.Event) []string {
	var types []string
	for _, e := range events {
		types = append(types, e.EventType)
	}
	return types
}

func assertEqual[T comparable](t *testing.T, name string, got, want []T) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
}

func TestAHappyOrderReachesConfirmed(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{{outcome: domain.OutcomePaymentSucceeded}}}

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	if store.order.Status != domain.StatusConfirmed || store.saga.Status != domain.SagaCompleted {
		t.Fatalf("order %s, saga %s", store.order.Status, store.saga.Status)
	}
	assertEqual(t, "commits", inv.commits, []string{"res_a", "res_b"})
	assertEqual(t, "events", eventTypes(store.events), []string{"OrderConfirmed"})
	if pay.requests[0].AmountMinor != 200000 || pay.requests[0].Currency != "NGN" || pay.requests[0].PaymentMethodID != "pm_ok" {
		t.Fatalf("charge = %+v", pay.requests[0])
	}
}

func TestKeysAreDerivedAndStableAcrossRetries(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{
		{err: errNetwork},
		{outcome: domain.OutcomePaymentUnknown},
		{outcome: domain.OutcomePaymentUnknown},
		{outcome: domain.OutcomePaymentSucceeded},
	}}

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	if len(pay.requests) != 4 {
		t.Fatalf("charges = %d, want 4", len(pay.requests))
	}
	for _, req := range pay.requests {
		if req.Key != "saga_1:start_payment" {
			t.Fatalf("charge key = %q", req.Key)
		}
	}
	assertEqual(t, "reserve keys", inv.reserveKeys, []string{"saga_1:reserve_inventory:a", "saga_1:reserve_inventory:b"})
}

func TestPaymentPendingIsRecordedBeforeTheCharge(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{{outcome: domain.OutcomePaymentSucceeded}}}
	var seen []domain.Status
	pay.observe = func() { seen = append(seen, store.order.Status) }

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	assertEqual(t, "order status at charge", seen, []domain.Status{domain.StatusPaymentPending})
}

func TestAPaymentCallThatNeverAnswersNeverReleases(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{{err: errNetwork}}}

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	if store.order.Status != domain.StatusManualReview || store.saga.Status != domain.SagaManualReview {
		t.Fatalf("order %s, saga %s", store.order.Status, store.saga.Status)
	}
	if len(pay.requests) != testPolicy.MaxRetries+1 {
		t.Fatalf("charges = %d, want %d", len(pay.requests), testPolicy.MaxRetries+1)
	}
	if len(inv.releases) != 0 {
		t.Fatalf("releases = %v, want none", inv.releases)
	}
	assertEqual(t, "events", eventTypes(store.events), []string{"OrderManualReviewRequired"})
	var payload app.SagaEventPayload
	if err := json.Unmarshal(store.events[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.OrderID != "ord_1" || payload.SagaID != "saga_1" || payload.Reason == "" {
		t.Fatalf("payload = %+v", payload)
	}
}

func TestAwaitingPaymentExtendsEveryHeldReservation(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	// start_payment answers unknown; the two await_payment steps answer unknown, then succeeded.
	pay := &fakePayments{answers: []answer{
		{outcome: domain.OutcomePaymentUnknown},
		{outcome: domain.OutcomePaymentUnknown},
		{outcome: domain.OutcomePaymentSucceeded},
	}}

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	if inv.extends["res_a"] != 2 || inv.extends["res_b"] != 2 {
		t.Fatalf("extends = %v, want 2 per reservation", inv.extends)
	}
	if len(inv.releases) != 0 {
		t.Fatalf("releases = %v, want none", inv.releases)
	}
}

func TestADeclinedPaymentReleasesThenCancels(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{{outcome: domain.OutcomePaymentFailed}}}

	runToEnd(t, newOrchestrator(store, inv, pay), store)

	assertEqual(t, "releases", inv.releases, []string{"res_a", "res_b"})
	if store.order.Status != domain.StatusCancelled {
		t.Fatalf("order %s", store.order.Status)
	}
	assertEqual(t, "events", eventTypes(store.events), []string{"OrderCancelled"})
}

func TestASupersededRecordStopsTheStep(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{}
	pay := &fakePayments{answers: []answer{{outcome: domain.OutcomePaymentSucceeded}}}
	store.recordErr = func(before domain.Saga, _ domain.Transition) error {
		if before.Step == domain.StepStartPayment {
			return app.ErrSagaSuperseded
		}
		return nil
	}
	o := newOrchestrator(store, inv, pay)

	for range 2 {
		if err := o.Step(context.Background(), store.saga); err != nil {
			t.Fatalf("Step: %v", err)
		}
	}

	if len(pay.requests) != 0 {
		t.Fatalf("charges = %d, want none", len(pay.requests))
	}
	if store.order.Status != domain.StatusInventoryReserved {
		t.Fatalf("order %s", store.order.Status)
	}
}

// TestEachCallErrorMapsToItsOutcome runs one step whose call fails and checks
// the saga the recorded outcome produced.
func TestAFailingExtendIsLoggedAndTheChargeStillSent(t *testing.T) {
	store, inv := newSagaFake(), &fakeInventory{extendErr: errNetwork}
	store.order.Status = domain.StatusAwaitingReconciliation
	store.saga.Step = domain.StepAwaitPayment
	store.saga.Reservations = []domain.HeldReservation{{SKU: "a", ID: "res_a"}}
	pay := &fakePayments{answers: []answer{{outcome: domain.OutcomePaymentSucceeded}}}
	var logs bytes.Buffer
	now := func() time.Time { return time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC) }
	o := app.NewOrchestrator(store, store, inv, pay, testPolicy, now, slog.New(slog.NewTextHandler(&logs, nil)))

	if err := o.Step(context.Background(), store.saga); err != nil {
		t.Fatalf("Step: %v", err)
	}

	if len(pay.requests) != 1 {
		t.Fatalf("charges = %d, want 1", len(pay.requests))
	}
	if !strings.Contains(logs.String(), "extend reservation failed") {
		t.Fatalf("log = %q, want an extend failure", logs.String())
	}
}

func TestEachCallErrorMapsToItsOutcome(t *testing.T) {
	held := []domain.HeldReservation{{SKU: "a", ID: "res_a"}, {SKU: "b", ID: "res_b"}}
	cases := []struct {
		name        string
		step        domain.Step
		order       domain.Status
		inv         *fakeInventory
		pay         answer
		wantStep    domain.Step
		wantStatus  domain.SagaStatus
		wantRetries int
	}{
		{"reserve out of stock", domain.StepReserveInventory, domain.StatusPending,
			&fakeInventory{reserveErr: map[string]error{"b": app.ErrOutOfStock}}, answer{},
			domain.StepReleaseInventory, domain.SagaRunning, 0},
		{"reserve rejected", domain.StepReserveInventory, domain.StatusPending,
			&fakeInventory{reserveErr: map[string]error{"a": app.ErrRejected}}, answer{},
			domain.StepReserveInventory, domain.SagaManualReview, 0},
		{"reserve transient", domain.StepReserveInventory, domain.StatusPending,
			&fakeInventory{reserveErr: map[string]error{"a": errNetwork}}, answer{},
			domain.StepReserveInventory, domain.SagaRunning, 1},
		{"charge rejected", domain.StepStartPayment, domain.StatusPaymentPending,
			&fakeInventory{}, answer{err: app.ErrRejected},
			domain.StepStartPayment, domain.SagaManualReview, 0},
		{"charge transient", domain.StepAwaitPayment, domain.StatusAwaitingReconciliation,
			&fakeInventory{}, answer{err: errNetwork},
			domain.StepAwaitPayment, domain.SagaRunning, 1},
		{"commit refused", domain.StepConfirmOrder, domain.StatusPaymentSucceeded,
			&fakeInventory{commitErr: app.ErrCommitRefused}, answer{},
			domain.StepConfirmOrder, domain.SagaManualReview, 0},
		{"commit rejected", domain.StepConfirmOrder, domain.StatusPaymentSucceeded,
			&fakeInventory{commitErr: app.ErrRejected}, answer{},
			domain.StepConfirmOrder, domain.SagaManualReview, 0},
		{"commit transient", domain.StepConfirmOrder, domain.StatusPaymentSucceeded,
			&fakeInventory{commitErr: errNetwork}, answer{},
			domain.StepConfirmOrder, domain.SagaRunning, 1},
		{"release rejected", domain.StepReleaseInventory, domain.StatusPaymentFailed,
			&fakeInventory{releaseErr: app.ErrRejected}, answer{},
			domain.StepReleaseInventory, domain.SagaRunning, 1},
		{"release transient", domain.StepReleaseInventory, domain.StatusPaymentFailed,
			&fakeInventory{releaseErr: errNetwork}, answer{},
			domain.StepReleaseInventory, domain.SagaRunning, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newSagaFake()
			store.order.Status = tc.order
			store.saga.Step = tc.step
			if tc.step != domain.StepReserveInventory {
				store.saga.Reservations = held
			}
			if tc.step == domain.StepReleaseInventory {
				store.saga.Cause = domain.CausePaymentDeclined
			}
			o := newOrchestrator(store, tc.inv, &fakePayments{answers: []answer{tc.pay}})

			if err := o.Step(context.Background(), store.saga); err != nil {
				t.Fatalf("Step: %v", err)
			}

			got := store.saga
			if got.Step != tc.wantStep || got.Status != tc.wantStatus || got.RetryCount != tc.wantRetries {
				t.Fatalf("saga at %s, %s, retries %d; want %s, %s, %d",
					got.Step, got.Status, got.RetryCount, tc.wantStep, tc.wantStatus, tc.wantRetries)
			}
		})
	}
}
