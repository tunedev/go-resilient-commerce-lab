package domain_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

var (
	now     = time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	earlier = now.Add(-time.Hour)
	policy  = domain.RetryPolicy{
		MaxRetries:   3,
		BaseBackoff:  time.Second,
		MaxBackoff:   8 * time.Second,
		PollInterval: 2 * time.Second,
	}
	held    = []domain.HeldReservation{{SKU: "switch-2", ID: "res_1"}, {SKU: "dock", ID: "res_2"}}
	partial = []domain.HeldReservation{{SKU: "switch-2", ID: "res_1"}}
)

// sagaAt returns a running saga parked at step with prior retry state that a
// step change must clear.
func sagaAt(step domain.Step, retries int) domain.Saga {
	s := domain.NewSaga("saga_1", "order_1", earlier)
	s.Step = step
	s.RetryCount = retries
	s.LastError = "earlier failure"
	s.NextAttemptAt = earlier
	s.Version = 7
	if step == domain.StepReleaseInventory {
		s.Cause = domain.CausePaymentDeclined
	}
	return s
}

type want struct {
	step       domain.Step
	status     domain.SagaStatus
	cause      domain.FailureCause
	orderTo    domain.Status
	orderEvent string
	retries    int
	due        time.Duration // NextAttemptAt - now
	lastError  string
}

func TestAdvance(t *testing.T) {
	manual := "payment requires manual review"
	cases := []struct {
		name   string
		saga   domain.Saga
		order  domain.Status
		result domain.Result
		want   want
	}{
		{"reserved", sagaAt(domain.StepReserveInventory, 1), domain.StatusPending,
			domain.Result{Outcome: domain.OutcomeReserved, Reservations: held},
			want{domain.StepStartPayment, domain.SagaRunning, domain.FailureCause{}, domain.StatusInventoryReserved, "", 0, 0, ""}},
		{"reservation failed", sagaAt(domain.StepReserveInventory, 1), domain.StatusPending,
			domain.Result{Outcome: domain.OutcomeReservationFailed, Reservations: partial},
			want{domain.StepReleaseInventory, domain.SagaRunning, domain.CauseReservationFailed, "", "", 0, 0, ""}},
		{"start succeeded", sagaAt(domain.StepStartPayment, 1), domain.StatusPaymentPending,
			domain.Result{Outcome: domain.OutcomePaymentSucceeded},
			want{domain.StepConfirmOrder, domain.SagaRunning, domain.FailureCause{}, domain.StatusPaymentSucceeded, "", 0, 0, ""}},
		{"await succeeded", sagaAt(domain.StepAwaitPayment, 1), domain.StatusAwaitingReconciliation,
			domain.Result{Outcome: domain.OutcomePaymentSucceeded},
			want{domain.StepConfirmOrder, domain.SagaRunning, domain.FailureCause{}, domain.StatusPaymentSucceeded, "", 0, 0, ""}},
		{"start failed", sagaAt(domain.StepStartPayment, 1), domain.StatusPaymentPending,
			domain.Result{Outcome: domain.OutcomePaymentFailed},
			want{domain.StepReleaseInventory, domain.SagaRunning, domain.CausePaymentDeclined, domain.StatusPaymentFailed, "", 0, 0, ""}},
		{"await failed", sagaAt(domain.StepAwaitPayment, 1), domain.StatusAwaitingReconciliation,
			domain.Result{Outcome: domain.OutcomePaymentFailed},
			want{domain.StepReleaseInventory, domain.SagaRunning, domain.CausePaymentDeclined, domain.StatusPaymentFailed, "", 0, 0, ""}},
		{"start unknown", sagaAt(domain.StepStartPayment, 1), domain.StatusPaymentPending,
			domain.Result{Outcome: domain.OutcomePaymentUnknown},
			want{domain.StepAwaitPayment, domain.SagaRunning, domain.FailureCause{}, domain.StatusAwaitingReconciliation, "", 0, 2 * time.Second, ""}},
		{"await unknown", sagaAt(domain.StepAwaitPayment, 2), domain.StatusAwaitingReconciliation,
			domain.Result{Outcome: domain.OutcomePaymentUnknown},
			want{domain.StepAwaitPayment, domain.SagaRunning, domain.FailureCause{}, "", "", 0, 2 * time.Second, "earlier failure"}},
		{"start manual", sagaAt(domain.StepStartPayment, 1), domain.StatusPaymentPending,
			domain.Result{Outcome: domain.OutcomePaymentManual},
			want{domain.StepStartPayment, domain.SagaManualReview, domain.FailureCause{}, domain.StatusManualReview, "OrderManualReviewRequired", 1, -time.Hour, manual}},
		{"await manual", sagaAt(domain.StepAwaitPayment, 1), domain.StatusAwaitingReconciliation,
			domain.Result{Outcome: domain.OutcomePaymentManual},
			want{domain.StepAwaitPayment, domain.SagaManualReview, domain.FailureCause{}, domain.StatusManualReview, "OrderManualReviewRequired", 1, -time.Hour, manual}},
		{"committed", sagaAt(domain.StepConfirmOrder, 1), domain.StatusPaymentSucceeded,
			domain.Result{Outcome: domain.OutcomeCommitted},
			want{domain.StepConfirmOrder, domain.SagaCompleted, domain.FailureCause{}, domain.StatusConfirmed, "OrderConfirmed", 1, -time.Hour, "earlier failure"}},
		{"commit refused", sagaAt(domain.StepConfirmOrder, 1), domain.StatusPaymentSucceeded,
			domain.Result{Outcome: domain.OutcomeCommitRefused, Detail: "reservation expired"},
			want{domain.StepConfirmOrder, domain.SagaManualReview, domain.FailureCause{}, domain.StatusManualReview, "OrderManualReviewRequired", 1, -time.Hour, "reservation expired"}},
		{"released", sagaAt(domain.StepReleaseInventory, 1), domain.StatusPaymentFailed,
			domain.Result{Outcome: domain.OutcomeReleased},
			want{domain.StepReleaseInventory, domain.SagaCompensated, domain.CausePaymentDeclined, domain.StatusCancelled, "OrderCancelled", 1, -time.Hour, "earlier failure"}},
		{"transient under the cap", sagaAt(domain.StepReserveInventory, 1), domain.StatusPending,
			domain.Result{Outcome: domain.OutcomeTransient, Detail: "timeout"},
			want{domain.StepReserveInventory, domain.SagaRunning, domain.FailureCause{}, "", "", 2, 2 * time.Second, "timeout"}},
		{"transient at the cap", sagaAt(domain.StepStartPayment, 2), domain.StatusPaymentPending,
			domain.Result{Outcome: domain.OutcomeTransient, Detail: "timeout"},
			want{domain.StepStartPayment, domain.SagaRunning, domain.FailureCause{}, "", "", 3, 4 * time.Second, "timeout"}},
		{"transient past the cap", sagaAt(domain.StepConfirmOrder, 3), domain.StatusPaymentSucceeded,
			domain.Result{Outcome: domain.OutcomeTransient, Detail: "timeout"},
			want{domain.StepConfirmOrder, domain.SagaManualReview, domain.FailureCause{}, domain.StatusManualReview, "OrderManualReviewRequired", 4, 8 * time.Second, "timeout"}},
		{"transient in compensation", sagaAt(domain.StepReleaseInventory, 30), domain.StatusPaymentFailed,
			domain.Result{Outcome: domain.OutcomeTransient, Detail: "timeout"},
			want{domain.StepReleaseInventory, domain.SagaRunning, domain.CausePaymentDeclined, "", "", 31, 8 * time.Second, "timeout"}},
		{"rejected", sagaAt(domain.StepReserveInventory, 1), domain.StatusPending,
			domain.Result{Outcome: domain.OutcomeRejected, Detail: "unknown sku"},
			want{domain.StepReserveInventory, domain.SagaManualReview, domain.FailureCause{}, domain.StatusManualReview, "OrderManualReviewRequired", 1, -time.Hour, "unknown sku"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, err := domain.Advance(tc.saga, tc.order, tc.result, policy, now)
			if err != nil {
				t.Fatalf("Advance: %v", err)
			}
			assertTransition(t, tr, tc.order, tc.want)
		})
	}
}

func assertTransition(t *testing.T, tr domain.Transition, order domain.Status, w want) {
	t.Helper()
	got := want{tr.Saga.Step, tr.Saga.Status, tr.Saga.Cause, tr.OrderTo, tr.OrderEvent,
		tr.Saga.RetryCount, tr.Saga.NextAttemptAt.Sub(now), tr.Saga.LastError}
	if got != w {
		t.Errorf("transition\n got %+v\nwant %+v", got, w)
	}
	if tr.OrderTo != "" && tr.OrderFrom != order {
		t.Errorf("OrderFrom = %s, want %s", tr.OrderFrom, order)
	}
	if tr.Saga.Version != 7 {
		t.Errorf("Version = %d, want the caller's 7", tr.Saga.Version)
	}
}

func TestAdvanceStepChangeRestartsTheStepClock(t *testing.T) {
	tr, err := domain.Advance(sagaAt(domain.StepStartPayment, 1), domain.StatusPaymentPending,
		domain.Result{Outcome: domain.OutcomePaymentSucceeded}, policy, now)
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if !tr.Saga.StepStartedAt.Equal(now) {
		t.Errorf("StepStartedAt = %v, want %v", tr.Saga.StepStartedAt, now)
	}
}

func TestAdvanceRecordsReservations(t *testing.T) {
	cases := []struct {
		outcome domain.Outcome
		held    []domain.HeldReservation
	}{
		{domain.OutcomeReserved, held},
		{domain.OutcomeReservationFailed, partial},
	}
	for _, tc := range cases {
		t.Run(string(tc.outcome), func(t *testing.T) {
			tr, err := domain.Advance(sagaAt(domain.StepReserveInventory, 0), domain.StatusPending,
				domain.Result{Outcome: tc.outcome, Reservations: tc.held}, policy, now)
			if err != nil {
				t.Fatalf("Advance: %v", err)
			}
			if !slices.Equal(tr.Saga.Reservations, tc.held) {
				t.Errorf("Reservations = %v, want %v", tr.Saga.Reservations, tc.held)
			}
		})
	}
}

func TestAdvanceRejectsResultsOutsideTheTable(t *testing.T) {
	completed := sagaAt(domain.StepConfirmOrder, 0)
	completed.Status = domain.SagaCompleted
	cases := []struct {
		name    string
		saga    domain.Saga
		order   domain.Status
		outcome domain.Outcome
	}{
		{"unknown in confirm", sagaAt(domain.StepConfirmOrder, 0), domain.StatusPaymentSucceeded, domain.OutcomePaymentUnknown},
		{"released in reserve", sagaAt(domain.StepReserveInventory, 0), domain.StatusPending, domain.OutcomeReleased},
		{"reserved in await", sagaAt(domain.StepAwaitPayment, 0), domain.StatusAwaitingReconciliation, domain.OutcomeReserved},
		{"rejected in release", sagaAt(domain.StepReleaseInventory, 0), domain.StatusPaymentFailed, domain.OutcomeRejected},
		{"committed on a completed saga", completed, domain.StatusConfirmed, domain.OutcomeCommitted},
		{"transient on a completed saga", completed, domain.StatusConfirmed, domain.OutcomeTransient},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := domain.Advance(tc.saga, tc.order, domain.Result{Outcome: tc.outcome}, policy, now)
			if !errors.Is(err, domain.ErrIllegalSagaResult) {
				t.Errorf("err = %v, want ErrIllegalSagaResult", err)
			}
		})
	}
}

func TestAdvanceRefusesAnIllegalOrderEdge(t *testing.T) {
	_, err := domain.Advance(sagaAt(domain.StepConfirmOrder, 0), domain.StatusPending,
		domain.Result{Outcome: domain.OutcomeCommitted}, policy, now)
	if !errors.Is(err, domain.ErrIllegalTransition) {
		t.Errorf("err = %v, want ErrIllegalTransition", err)
	}
}

func TestBackoffDoublesAndCaps(t *testing.T) {
	cases := []struct {
		retries int
		backoff time.Duration
	}{
		{0, time.Second}, {1, 2 * time.Second}, {2, 4 * time.Second},
		{3, 8 * time.Second}, {4, 8 * time.Second}, {5, 8 * time.Second},
		{40, 8 * time.Second},
	}
	for _, tc := range cases {
		tr, err := domain.Advance(sagaAt(domain.StepReleaseInventory, tc.retries), domain.StatusPaymentFailed,
			domain.Result{Outcome: domain.OutcomeTransient}, policy, now)
		if err != nil {
			t.Fatalf("Advance: %v", err)
		}
		if got := tr.Saga.NextAttemptAt.Sub(now); got != tc.backoff {
			t.Errorf("RetryCount %d: backoff %v, want %v", tc.retries, got, tc.backoff)
		}
	}
}

func TestAdvanceAppliesJitterToTheCappedBackoff(t *testing.T) {
	p := policy
	p.Jitter = func(d time.Duration) time.Duration { return d / 4 }
	tr, err := domain.Advance(sagaAt(domain.StepReleaseInventory, 10), domain.StatusPaymentFailed,
		domain.Result{Outcome: domain.OutcomeTransient}, p, now)
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if got := tr.Saga.NextAttemptAt.Sub(now); got != 2*time.Second {
		t.Errorf("backoff %v, want 2s (jitter of the 8s cap)", got)
	}
}

func TestEqualJitterStaysInRange(t *testing.T) {
	d := 8 * time.Second
	seen := map[time.Duration]bool{}
	for range 1000 {
		got := domain.EqualJitter(d)
		if got < d/2 || got > d {
			t.Fatalf("EqualJitter(%v) = %v, want within [%v, %v]", d, got, d/2, d)
		}
		seen[got] = true
	}
	if len(seen) < 2 {
		t.Errorf("EqualJitter returned one value over 1000 draws")
	}
}

func TestTransientPastTheCapEscalatesExceptInCompensation(t *testing.T) {
	transient := domain.Result{Outcome: domain.OutcomeTransient, Detail: "timeout"}
	tr, err := domain.Advance(sagaAt(domain.StepReserveInventory, 3), domain.StatusPending, transient, policy, now)
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if tr.Saga.Status != domain.SagaManualReview || tr.OrderTo != domain.StatusManualReview {
		t.Errorf("reserve_inventory past the cap: status %s, order -> %q; want escalation", tr.Saga.Status, tr.OrderTo)
	}

	tr, err = domain.Advance(sagaAt(domain.StepReleaseInventory, 30), domain.StatusPaymentFailed, transient, policy, now)
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if tr.Saga.Status != domain.SagaRunning || tr.OrderTo != "" {
		t.Errorf("release_inventory past the cap: status %s, order -> %q; want still running", tr.Saga.Status, tr.OrderTo)
	}
}

func TestAnUnknownPaymentNeverCompensates(t *testing.T) {
	starts := []struct {
		step  domain.Step
		order domain.Status
	}{
		{domain.StepStartPayment, domain.StatusPaymentPending},
		{domain.StepAwaitPayment, domain.StatusAwaitingReconciliation},
	}
	results := []struct {
		name    string
		retries int
		result  domain.Result
	}{
		{"unknown", 0, domain.Result{Outcome: domain.OutcomePaymentUnknown}},
		{"transient", 0, domain.Result{Outcome: domain.OutcomeTransient}},
		{"transient past the cap", 3, domain.Result{Outcome: domain.OutcomeTransient}},
		{"rejected", 0, domain.Result{Outcome: domain.OutcomeRejected}},
	}
	for _, st := range starts {
		for _, rs := range results {
			t.Run(string(st.step)+"/"+rs.name, func(t *testing.T) {
				tr, err := domain.Advance(sagaAt(st.step, rs.retries), st.order, rs.result, policy, now)
				if err != nil {
					t.Fatalf("Advance: %v", err)
				}
				if tr.Saga.Step == domain.StepReleaseInventory || tr.OrderTo == domain.StatusCancelled {
					t.Errorf("saga compensated after %s: an unknown payment may have charged the customer, "+
						"so releasing their stock is the bug this lab exists to demonstrate", rs.name)
				}
			})
		}
	}
}

func TestCompensateRefusesTheZeroCause(t *testing.T) {
	_, err := domain.Compensate(sagaAt(domain.StepStartPayment, 0), domain.FailureCause{}, now)
	if !errors.Is(err, domain.ErrNoCause) {
		t.Errorf("err = %v, want ErrNoCause", err)
	}
}

func TestParseFailureCause(t *testing.T) {
	for _, c := range []domain.FailureCause{domain.CauseReservationFailed, domain.CausePaymentDeclined} {
		got, err := domain.ParseFailureCause(c.String())
		if err != nil || got != c {
			t.Errorf("ParseFailureCause(%q) = %v, %v; want %v", c.String(), got, err, c)
		}
	}
	if got, err := domain.ParseFailureCause(""); err != nil || got != (domain.FailureCause{}) {
		t.Errorf(`ParseFailureCause("") = %v, %v; want zero, nil`, got, err)
	}
	if _, err := domain.ParseFailureCause("payment_unknown"); !errors.Is(err, domain.ErrNoCause) {
		t.Errorf(`ParseFailureCause("payment_unknown") err = %v, want ErrNoCause`, err)
	}
}

func TestBeginPayment(t *testing.T) {
	start := sagaAt(domain.StepStartPayment, 0)

	tr, ok, err := domain.BeginPayment(start, domain.StatusInventoryReserved)
	if err != nil || !ok || tr.OrderFrom != domain.StatusInventoryReserved || tr.OrderTo != domain.StatusPaymentPending {
		t.Errorf("from inventory_reserved: %+v, %v, %v; want the payment_pending edge", tr, ok, err)
	}

	tr, ok, err = domain.BeginPayment(start, domain.StatusPaymentPending)
	if err != nil || ok || tr.OrderTo != "" {
		t.Errorf("from payment_pending: %+v, %v, %v; want zero, false, nil", tr, ok, err)
	}

	if _, _, err = domain.BeginPayment(start, domain.StatusPending); !errors.Is(err, domain.ErrIllegalSagaResult) {
		t.Errorf("from pending: err = %v, want ErrIllegalSagaResult", err)
	}
	if _, _, err = domain.BeginPayment(sagaAt(domain.StepConfirmOrder, 0), domain.StatusInventoryReserved); !errors.Is(err, domain.ErrIllegalSagaResult) {
		t.Errorf("at confirm_order: err = %v, want ErrIllegalSagaResult", err)
	}
}

func TestStepKeysAreDerived(t *testing.T) {
	if got := domain.StepKey("saga_1", domain.StepStartPayment); got != "saga_1:start_payment" {
		t.Errorf("StepKey = %q", got)
	}
	if got := domain.ItemKey("saga_1", domain.StepReserveInventory, "switch-2"); got != "saga_1:reserve_inventory:switch-2" {
		t.Errorf("ItemKey = %q", got)
	}
}
