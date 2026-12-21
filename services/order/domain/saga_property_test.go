package domain_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

var walkOutcomes = []domain.Outcome{
	domain.OutcomeReserved, domain.OutcomeReservationFailed,
	domain.OutcomePaymentSucceeded, domain.OutcomePaymentFailed,
	domain.OutcomePaymentUnknown, domain.OutcomePaymentManual,
	domain.OutcomeCommitted, domain.OutcomeCommitRefused,
	domain.OutcomeReleased, domain.OutcomeTransient, domain.OutcomeRejected,
}

const beginPaymentLabel = "BeginPayment"

// walkState is a node of the walk. RetryCount is clamped to MaxRetries+1
// because release_inventory retries are uncapped.
type walkState struct {
	Step   domain.Step
	Status domain.SagaStatus
	Retry  int
	Order  domain.Status
}

func (w walkState) String() string {
	return fmt.Sprintf("%s/%s/retry=%d/order=%s", w.Step, w.Status, w.Retry, w.Order)
}

type walkEdge struct {
	From    walkState
	Outcome string
	To      walkState
}

func (e walkEdge) String() string { return fmt.Sprintf("%s --%s--> %s", e.From, e.Outcome, e.To) }

type walk struct {
	edges  []walkEdge
	parent map[walkState]walkEdge
	start  walkState
	out    map[walkState]int
}

func keyOf(s domain.Saga, order domain.Status, maxRetries int) walkState {
	return walkState{s.Step, s.Status, min(s.RetryCount, maxRetries+1), order}
}

// successors applies every outcome, plus BeginPayment at start_payment, to a
// concrete saga and returns the legal edges as (label, saga, order).
func successors(s domain.Saga, order domain.Status, p domain.RetryPolicy, at time.Time) (labels []string, sagas []domain.Saga, orders []domain.Status) {
	add := func(label string, next domain.Saga, o domain.Status) {
		labels, sagas, orders = append(labels, label), append(sagas, next), append(orders, o)
	}
	if s.Step == domain.StepStartPayment {
		if t, ok, err := domain.BeginPayment(s, order); err == nil && ok {
			add(beginPaymentLabel, t.Saga, t.OrderTo)
		}
	}
	for _, o := range walkOutcomes {
		t, err := domain.Advance(s, order, domain.Result{Outcome: o}, p, at)
		if err != nil {
			continue
		}
		next := order
		if t.OrderTo != "" {
			next = t.OrderTo
		}
		add(string(o), t.Saga, next)
	}
	return
}

func runWalk(p domain.RetryPolicy) *walk {
	at := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	root := domain.NewSaga("saga", "order", at)
	w := &walk{parent: map[walkState]walkEdge{}, out: map[walkState]int{}}
	w.start = keyOf(root, domain.StatusPending, p.MaxRetries)
	type node struct {
		saga  domain.Saga
		order domain.Status
	}
	seen := map[walkState]bool{w.start: true}
	queue := []node{{root, domain.StatusPending}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		from := keyOf(cur.saga, cur.order, p.MaxRetries)
		if cur.saga.Status != domain.SagaRunning {
			continue
		}
		labels, sagas, orders := successors(cur.saga, cur.order, p, at)
		for i, label := range labels {
			to := keyOf(sagas[i], orders[i], p.MaxRetries)
			e := walkEdge{from, label, to}
			w.edges = append(w.edges, e)
			w.out[from]++
			if !seen[to] {
				seen[to] = true
				w.parent[to] = e
				queue = append(queue, node{sagas[i], orders[i]})
			}
		}
	}
	return w
}

// pathTo renders the edges from the start state to s.
func (w *walk) pathTo(s walkState) string {
	var steps []string
	for s != w.start {
		e := w.parent[s]
		steps = append([]string{e.String()}, steps...)
		s = e.From
	}
	return "\n  " + strings.Join(steps, "\n  ")
}

func (w *walk) fail(t *testing.T, e walkEdge, why string) {
	t.Helper()
	t.Errorf("%s\n  edge: %s\n  path to source:%s", why, e, w.pathTo(e.From))
}

func TestNoReachableStateCompensatesWithoutADefinitiveFailure(t *testing.T) {
	p := domain.RetryPolicy{
		MaxRetries: 2, BaseBackoff: time.Second, MaxBackoff: 8 * time.Second, PollInterval: 2 * time.Second,
	}
	w := runWalk(p)
	reached := map[domain.Status]bool{}
	states := map[walkState]bool{w.start: true}
	for _, e := range w.edges {
		states[e.From], states[e.To] = true, true
		reached[e.To.Order] = true
		checkEdge(t, w, e)
	}
	for s := range states {
		if s.Status == domain.SagaRunning && w.out[s] == 0 {
			t.Errorf("running state has no outgoing edge: %s\n  path:%s", s, w.pathTo(s))
		}
	}
	for _, want := range []domain.Status{domain.StatusConfirmed, domain.StatusCancelled, domain.StatusManualReview} {
		if !reached[want] {
			t.Errorf("order status %s is never reached", want)
		}
	}
	t.Logf("walk visited %d states and %d edges", len(states), len(w.edges))
}

func checkEdge(t *testing.T, w *walk, e walkEdge) {
	t.Helper()
	entersRelease := e.To.Step == domain.StepReleaseInventory && e.From.Step != domain.StepReleaseInventory
	definitive := e.Outcome == string(domain.OutcomeReservationFailed) || e.Outcome == string(domain.OutcomePaymentFailed)
	if entersRelease && !definitive {
		w.fail(t, e, "compensation entered without a definitive failure")
	}
	inFlight := e.From.Order == domain.StatusPaymentPending || e.From.Order == domain.StatusAwaitingReconciliation
	if entersRelease && inFlight && e.Outcome != string(domain.OutcomePaymentFailed) {
		w.fail(t, e, "compensation entered from an in-flight payment without PaymentFailed")
	}
	if e.From.Order != e.To.Order && !e.From.Order.CanTransitionTo(e.To.Order) {
		w.fail(t, e, "illegal order status change")
	}
}
