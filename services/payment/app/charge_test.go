package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

// byKeyResult is one queued response for a ByKey call.
type byKeyResult struct {
	payment domain.Payment
	err     error
}

// fakeStore is a hand-written PaymentStore for the use case tests. Each
// method records what it was called with and returns whatever the test
// configured.
type fakeStore struct {
	byKeyResults []byKeyResult
	byKeyCalls   int

	createErr   error
	createCalls int
	created     domain.Payment

	settleResult domain.Payment
	settleErr    error
	settleCalls  int
	settleID     string
	settleNext   domain.Status
	settleRef    string
	settleEvents []outbox.Event
}

func (f *fakeStore) Create(_ context.Context, p domain.Payment) error {
	f.createCalls++
	f.created = p
	return f.createErr
}

func (f *fakeStore) Settle(_ context.Context, id string, next domain.Status, providerRef string, events []outbox.Event) (domain.Payment, error) {
	f.settleCalls++
	f.settleID = id
	f.settleNext = next
	f.settleRef = providerRef
	f.settleEvents = events
	return f.settleResult, f.settleErr
}

func (f *fakeStore) ByKey(_ context.Context, _ string) (domain.Payment, error) {
	if f.byKeyCalls >= len(f.byKeyResults) {
		return domain.Payment{}, domain.ErrPaymentNotFound
	}
	result := f.byKeyResults[f.byKeyCalls]
	f.byKeyCalls++
	return result.payment, result.err
}

func (f *fakeStore) ByID(_ context.Context, _ string) (domain.Payment, error) {
	return domain.Payment{}, domain.ErrPaymentNotFound
}

// ClaimReconcilable and PromoteStaleProcessing are exercised by
// reconcile_test.go, not by the Charge use case tests. Stub implementations
// only keep fakeStore satisfying app.PaymentStore.
func (f *fakeStore) ClaimReconcilable(_ context.Context, _, _ time.Duration, _ int) ([]domain.Payment, error) {
	return nil, nil
}

func (f *fakeStore) PromoteStaleProcessing(_ context.Context, _ time.Duration, _ int, _ func(domain.Payment) (outbox.Event, error)) (int, error) {
	return 0, nil
}

// fakeCharger is a hand-written Charger for the use case tests.
type fakeCharger struct {
	result      app.ChargeResult
	err         error
	chargeCalls int
	lastInput   app.ChargeInput
}

func (f *fakeCharger) Charge(_ context.Context, in app.ChargeInput) (app.ChargeResult, error) {
	f.chargeCalls++
	f.lastInput = in
	return f.result, f.err
}

func newCharge(store app.PaymentStore, charger app.Charger) *app.Charge {
	return app.NewCharge(store, charger, func() string { return "pay_test" })
}

func validChargeCommand() app.ChargeCommand {
	return app.ChargeCommand{
		OrderID:         "order_1",
		AmountMinor:     1000,
		Currency:        "USD",
		PaymentMethodID: "pm_ok",
		IdempotencyKey:  "key_1",
	}
}

func TestChargeSucceedsOnADefinitiveSuccess(t *testing.T) {
	store := &fakeStore{settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusSucceeded}}
	charger := &fakeCharger{result: app.ChargeResult{Reference: "ref_1", Definitive: true, Succeeded: true}}
	cmd := validChargeCommand()

	p, _, err := newCharge(store, charger).Execute(context.Background(), cmd)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	wantCreated := domain.Payment{
		ID:             "pay_test",
		OrderID:        cmd.OrderID,
		AmountMinor:    cmd.AmountMinor,
		Currency:       cmd.Currency,
		Status:         domain.StatusProcessing,
		IdempotencyKey: cmd.IdempotencyKey,
	}
	if store.created != wantCreated {
		t.Errorf("Create received %+v, want %+v", store.created, wantCreated)
	}
	if store.settleID != "pay_test" {
		t.Errorf("Settle id = %q, want pay_test", store.settleID)
	}
	wantInput := app.ChargeInput{
		IdempotencyKey:  cmd.IdempotencyKey,
		OrderID:         cmd.OrderID,
		AmountMinor:     cmd.AmountMinor,
		Currency:        cmd.Currency,
		PaymentMethodID: cmd.PaymentMethodID,
	}
	if charger.lastInput != wantInput {
		t.Errorf("Charge input = %+v, want %+v", charger.lastInput, wantInput)
	}

	if p.Status != domain.StatusSucceeded {
		t.Errorf("Status = %q, want %q", p.Status, domain.StatusSucceeded)
	}
	if store.settleNext != domain.StatusSucceeded {
		t.Errorf("Settle next = %q, want %q", store.settleNext, domain.StatusSucceeded)
	}
	if store.settleRef != "ref_1" {
		t.Errorf("Settle providerRef = %q, want ref_1", store.settleRef)
	}
	if len(store.settleEvents) != 1 {
		t.Fatalf("emitted %d events, want 1", len(store.settleEvents))
	}
	if e := store.settleEvents[0]; e.EventType != "PaymentSucceeded" {
		t.Errorf("EventType = %q, want PaymentSucceeded", e.EventType)
	}
}

func TestChargeFailsOnADefinitiveDecline(t *testing.T) {
	store := &fakeStore{settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusFailed}}
	charger := &fakeCharger{result: app.ChargeResult{Reference: "ref_1", Definitive: true, Succeeded: false}}

	p, _, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if p.Status != domain.StatusFailed {
		t.Errorf("Status = %q, want %q", p.Status, domain.StatusFailed)
	}
	if store.settleNext != domain.StatusFailed {
		t.Errorf("Settle next = %q, want %q", store.settleNext, domain.StatusFailed)
	}
	if len(store.settleEvents) != 1 {
		t.Fatalf("emitted %d events, want 1", len(store.settleEvents))
	}
	if e := store.settleEvents[0]; e.EventType != "PaymentFailed" {
		t.Errorf("EventType = %q, want PaymentFailed", e.EventType)
	}
}

func TestChargeIsUnknownWhenTheProviderErrors(t *testing.T) {
	store := &fakeStore{settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusUnknown}}
	charger := &fakeCharger{err: context.DeadlineExceeded}

	p, _, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute returned an error for an unknown outcome: %v", err)
	}

	if p.Status != domain.StatusUnknown {
		t.Errorf("Status = %q, want %q", p.Status, domain.StatusUnknown)
	}
	if store.settleNext != domain.StatusUnknown {
		t.Errorf("Settle next = %q, want %q", store.settleNext, domain.StatusUnknown)
	}
	if len(store.settleEvents) != 1 {
		t.Fatalf("emitted %d events, want 1", len(store.settleEvents))
	}
	if e := store.settleEvents[0]; e.EventType != "PaymentUnknown" {
		t.Errorf("EventType = %q, want PaymentUnknown", e.EventType)
	}
}

func TestChargeIsUnknownWhenTheAnswerIsNotDefinitive(t *testing.T) {
	store := &fakeStore{settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusUnknown}}
	charger := &fakeCharger{result: app.ChargeResult{Definitive: false, Succeeded: true}}

	p, _, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if p.Status != domain.StatusUnknown {
		t.Errorf("Status = %q, want %q", p.Status, domain.StatusUnknown)
	}
	if store.settleNext != domain.StatusUnknown {
		t.Errorf("Settle next = %q, want %q", store.settleNext, domain.StatusUnknown)
	}
}

func TestChargeReplaysAKnownKey(t *testing.T) {
	existing := domain.Payment{ID: "pay_existing", Status: domain.StatusSucceeded}
	store := &fakeStore{byKeyResults: []byKeyResult{{payment: existing}}}
	charger := &fakeCharger{}

	p, _, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if p != existing {
		t.Errorf("p = %+v, want %+v", p, existing)
	}
	if charger.chargeCalls != 0 {
		t.Errorf("charger called %d times, want 0", charger.chargeCalls)
	}
	if store.createCalls != 0 {
		t.Errorf("Create called %d times, want 0", store.createCalls)
	}
}

func TestChargeRecoversFromADuplicateKeyRace(t *testing.T) {
	winner := domain.Payment{ID: "pay_winner", Status: domain.StatusProcessing}
	store := &fakeStore{
		byKeyResults: []byKeyResult{
			{err: domain.ErrPaymentNotFound},
			{payment: winner},
		},
		createErr: app.ErrDuplicateKey,
	}
	charger := &fakeCharger{}

	p, _, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if p != winner {
		t.Errorf("p = %+v, want winner %+v", p, winner)
	}
	if store.createCalls != 1 {
		t.Errorf("Create called %d times, want 1", store.createCalls)
	}
	if store.byKeyCalls != 2 {
		t.Errorf("ByKey called %d times, want 2", store.byKeyCalls)
	}
	if charger.chargeCalls != 0 {
		t.Errorf("charger called %d times, want 0: a lost race never reaches the provider", charger.chargeCalls)
	}
}

func TestChargeSurfacesALookupFailure(t *testing.T) {
	lookupErr := errors.New("connection reset")
	store := &fakeStore{byKeyResults: []byKeyResult{{err: lookupErr}}}
	charger := &fakeCharger{}

	_, created, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if !errors.Is(err, lookupErr) {
		t.Fatalf("err = %v, want the lookup error", err)
	}
	if created {
		t.Error("created = true, want false: Execute returned an error")
	}
	if charger.chargeCalls != 0 {
		t.Errorf("charger called %d times, want 0", charger.chargeCalls)
	}
	if store.createCalls != 0 {
		t.Errorf("Create called %d times, want 0", store.createCalls)
	}
}

func TestChargeRejectsInvalidCommands(t *testing.T) {
	cases := []struct {
		name string
		cmd  app.ChargeCommand
		want error
	}{
		{"no order id", app.ChargeCommand{Currency: "USD", PaymentMethodID: "pm_ok", IdempotencyKey: "k", AmountMinor: 100}, domain.ErrMissingOrderID},
		{"no currency", app.ChargeCommand{OrderID: "order_1", PaymentMethodID: "pm_ok", IdempotencyKey: "k", AmountMinor: 100}, domain.ErrMissingCurrency},
		{"no payment method id", app.ChargeCommand{OrderID: "order_1", Currency: "USD", IdempotencyKey: "k", AmountMinor: 100}, domain.ErrMissingPaymentMethodID},
		{"no idempotency key", app.ChargeCommand{OrderID: "order_1", Currency: "USD", PaymentMethodID: "pm_ok", AmountMinor: 100}, domain.ErrMissingIdempotencyKey},
		{"zero amount", app.ChargeCommand{OrderID: "order_1", Currency: "USD", PaymentMethodID: "pm_ok", IdempotencyKey: "k"}, domain.ErrInvalidAmount},
		{"negative amount", app.ChargeCommand{OrderID: "order_1", Currency: "USD", PaymentMethodID: "pm_ok", IdempotencyKey: "k", AmountMinor: -100}, domain.ErrInvalidAmount},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{}
			charger := &fakeCharger{}
			_, _, err := newCharge(store, charger).Execute(context.Background(), tc.cmd)
			if !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
			if store.createCalls != 0 || store.byKeyCalls != 0 {
				t.Error("the store was called for an invalid command")
			}
			if charger.chargeCalls != 0 {
				t.Error("the charger was called for an invalid command")
			}
		})
	}
}

func TestChargeReportsCreatedTrueForAFreshCharge(t *testing.T) {
	store := &fakeStore{settleResult: domain.Payment{ID: "pay_test", Status: domain.StatusSucceeded}}
	charger := &fakeCharger{result: app.ChargeResult{Reference: "ref_1", Definitive: true, Succeeded: true}}

	_, created, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if !created {
		t.Error("created = false, want true: this call ran Create and settled the payment")
	}
}

func TestChargeReportsCreatedFalseForAReplayedKey(t *testing.T) {
	existing := domain.Payment{ID: "pay_existing", Status: domain.StatusSucceeded}
	store := &fakeStore{byKeyResults: []byKeyResult{{payment: existing}}}
	charger := &fakeCharger{}

	_, created, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if created {
		t.Error("created = true, want false: the early ByKey hit read back an existing payment")
	}
}

func TestChargeReportsCreatedFalseForADuplicateKeyRecovery(t *testing.T) {
	winner := domain.Payment{ID: "pay_winner", Status: domain.StatusProcessing}
	store := &fakeStore{
		byKeyResults: []byKeyResult{
			{err: domain.ErrPaymentNotFound},
			{payment: winner},
		},
		createErr: app.ErrDuplicateKey,
	}
	charger := &fakeCharger{}

	_, created, err := newCharge(store, charger).Execute(context.Background(), validChargeCommand())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if created {
		t.Error("created = true, want false: a concurrent request won, this call only read the winner back")
	}
}
