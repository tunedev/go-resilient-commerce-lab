//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	orderpg "github.com/tunedev/go-resilient-commerce-lab/services/order/adapter/postgres"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

var _ app.SagaStore = (*orderpg.Store)(nil)

// seedSaga writes order ord_<n> in status with saga saga_<n> due at due.
func seedSaga(t *testing.T, ctx context.Context, store *orderpg.Store, n int, status domain.Status, due time.Time) domain.Saga {
	t.Helper()
	order := sampleOrder()
	order.ID = fmt.Sprintf("ord_%d", n)
	order.Status = status
	saga := domain.NewSaga(fmt.Sprintf("saga_%d", n), order.ID, time.Now())
	saga.NextAttemptAt = due
	if err := store.CreateOrder(ctx, order, saga, nil, nil); err != nil {
		t.Fatalf("CreateOrder %s: %v", order.ID, err)
	}
	return saga
}

func newEvent(t *testing.T, orderID, eventType string) outbox.Event {
	t.Helper()
	e, err := outbox.NewEvent("order", orderID, eventType, map[string]string{"order_id": orderID})
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}
	return e
}

// warmPool holds n connections at once, so the pool keeps n idle physical
// connections for the race that follows.
func warmPool(t *testing.T, ctx context.Context, pool *pgxpool.Pool, n int) {
	t.Helper()
	for range n {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		defer conn.Release()
	}
}

func sagaIDs(sagas []domain.Saga) []string {
	ids := make([]string, len(sagas))
	for i, s := range sagas {
		ids[i] = s.ID
	}
	return ids
}

func TestClaimDueLeasesWhatItReturns(t *testing.T) {
	ctx, _, store := newStore(t)
	now := time.Now()
	seedSaga(t, ctx, store, 1, domain.StatusPending, now.Add(-time.Minute))
	seedSaga(t, ctx, store, 2, domain.StatusPending, now.Add(-2*time.Minute))
	seedSaga(t, ctx, store, 3, domain.StatusPending, now.Add(time.Hour))

	got, err := store.ClaimDue(ctx, 30*time.Second, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if ids := sagaIDs(got); !slices.Equal(ids, []string{"saga_2", "saga_1"}) {
		t.Fatalf("claimed %v, want [saga_2 saga_1]", ids)
	}
	if !got[0].NextAttemptAt.After(now) {
		t.Errorf("NextAttemptAt = %v, want the lease beyond %v", got[0].NextAttemptAt, now)
	}

	again, err := store.ClaimDue(ctx, 30*time.Second, 10)
	if err != nil {
		t.Fatalf("second ClaimDue: %v", err)
	}
	if len(again) != 0 {
		t.Errorf("second claim returned %v, want none", sagaIDs(again))
	}
}

func TestClaimDueNeverClaimsATerminalSaga(t *testing.T) {
	ctx, pool, store := newStore(t)
	seedSaga(t, ctx, store, 1, domain.StatusConfirmed, time.Now().Add(-time.Minute))
	if _, err := pool.Exec(ctx, `UPDATE order_sagas SET status = 'completed' WHERE id = 'saga_1'`); err != nil {
		t.Fatalf("complete saga: %v", err)
	}

	got, err := store.ClaimDue(ctx, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("claimed %v, want none", sagaIDs(got))
	}
}

func TestConcurrentClaimsNeverShareASaga(t *testing.T) {
	ctx, pool, store := newStore(t)
	for n := range 20 {
		seedSaga(t, ctx, store, n, domain.StatusPending, time.Now().Add(-time.Minute))
	}
	warmPool(t, ctx, pool, 4)

	var (
		mu      sync.Mutex
		claimed []string
		wg      sync.WaitGroup
	)
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			for range 10 {
				sagas, err := store.ClaimDue(ctx, time.Minute, 5)
				if err != nil {
					t.Errorf("ClaimDue: %v", err)
					return
				}
				if len(sagas) == 0 {
					return
				}
				mu.Lock()
				claimed = append(claimed, sagaIDs(sagas)...)
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()

	slices.Sort(claimed)
	if unique := slices.Compact(slices.Clone(claimed)); len(claimed) != 20 || len(unique) != 20 {
		t.Errorf("claimed %d ids, %d unique, want 20 and 20", len(claimed), len(unique))
	}
}

func reserved(t *testing.T, before domain.Saga, held ...domain.HeldReservation) domain.Transition {
	t.Helper()
	tr, err := domain.Advance(before, domain.StatusPending,
		domain.Result{Outcome: domain.OutcomeReserved, Reservations: held}, domain.RetryPolicy{}, time.Now())
	if err != nil {
		t.Fatalf("Advance: %v", err)
	}
	return tr
}

func compensating(t *testing.T, before domain.Saga) domain.Transition {
	t.Helper()
	next, err := domain.Compensate(before, domain.CauseReservationFailed, time.Now())
	if err != nil {
		t.Fatalf("Compensate: %v", err)
	}
	return domain.Transition{Saga: next}
}

func TestRecordRefusesAStaleVersion(t *testing.T) {
	ctx, pool, store := newStore(t)
	before := seedSaga(t, ctx, store, 1, domain.StatusPending, time.Now())
	first := newEvent(t, "ord_1", "First")

	if _, err := store.Record(ctx, before, compensating(t, before), []outbox.Event{first}); err != nil {
		t.Fatalf("first Record: %v", err)
	}
	_, err := store.Record(ctx, before, reserved(t, before), []outbox.Event{newEvent(t, "ord_1", "Second")})
	if !errors.Is(err, app.ErrSagaSuperseded) {
		t.Fatalf("second Record err = %v, want ErrSagaSuperseded", err)
	}

	got, err := store.ClaimDue(ctx, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if len(got) != 1 || got[0].Version != 1 || got[0].Step != domain.StepReleaseInventory ||
		got[0].Cause != domain.CauseReservationFailed {
		t.Errorf("saga = %+v, want version 1 compensating for reservation_failed", got)
	}
	assertCount(t, ctx, pool, `SELECT count(*) FROM orders WHERE status = 'pending'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events`, 1)
	assertCount(t, ctx, pool, fmt.Sprintf(`SELECT count(*) FROM outbox_events WHERE id = '%s'`, first.ID), 1)
}

// TestRecordReportsSupersededBeforeAnIllegalOrderEdge replays a transition
// whose order edge the first record already took: the stale caller learns it
// was superseded, not that the edge is illegal.
func TestRecordReportsSupersededBeforeAnIllegalOrderEdge(t *testing.T) {
	ctx, _, store := newStore(t)
	before := seedSaga(t, ctx, store, 1, domain.StatusPending, time.Now())
	tr := reserved(t, before)

	if _, err := store.Record(ctx, before, tr, nil); err != nil {
		t.Fatalf("first Record: %v", err)
	}
	_, err := store.Record(ctx, before, tr, nil)
	if !errors.Is(err, app.ErrSagaSuperseded) {
		t.Fatalf("second Record err = %v, want ErrSagaSuperseded", err)
	}
}

func TestRecordRefusesAnOrderNotInAPredecessor(t *testing.T) {
	ctx, pool, store := newStore(t)
	before := seedSaga(t, ctx, store, 1, domain.StatusAwaitingReconciliation, time.Now())
	next := before
	next.Status = domain.SagaCompensated
	tr := domain.Transition{Saga: next, OrderFrom: domain.StatusAwaitingReconciliation,
		OrderTo: domain.StatusCancelled, OrderEvent: "OrderCancelled"}

	_, err := store.Record(ctx, before, tr, []outbox.Event{newEvent(t, "ord_1", "OrderCancelled")})
	if !errors.Is(err, domain.ErrIllegalTransition) {
		t.Fatalf("err = %v, want ErrIllegalTransition", err)
	}

	assertCount(t, ctx, pool, `SELECT count(*) FROM order_sagas WHERE version = 0 AND status = 'running'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM orders WHERE status = 'awaiting_reconciliation'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events`, 0)
}

func TestRecordWritesSagaOrderEventAndReservationsTogether(t *testing.T) {
	ctx, pool, store := newStore(t)
	before := seedSaga(t, ctx, store, 1, domain.StatusPending, time.Now())
	held := domain.HeldReservation{SKU: "playstation-5", ID: "res_1"}

	recorded, err := store.Record(ctx, before, reserved(t, before, held), []outbox.Event{newEvent(t, "ord_1", "Reserved")})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if recorded.Version != 1 {
		t.Errorf("Version = %d, want 1", recorded.Version)
	}

	assertCount(t, ctx, pool, `SELECT count(*) FROM orders WHERE status = 'inventory_reserved'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events WHERE event_type = 'Reserved'`, 1)

	got, err := store.ClaimDue(ctx, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("claimed %v, want saga_1", sagaIDs(got))
	}
	s := got[0]
	if s.Version != 1 || s.Step != domain.StepStartPayment || s.Status != domain.SagaRunning ||
		s.Cause != (domain.FailureCause{}) || !slices.Equal(s.Reservations, []domain.HeldReservation{held}) {
		t.Errorf("saga = %+v, want version 1 at start_payment holding %v", s, held)
	}
}

func TestRecordRollsBackWhenTheOutboxAppendFails(t *testing.T) {
	ctx, pool, store := newStore(t)
	before := seedSaga(t, ctx, store, 1, domain.StatusPending, time.Now())
	dup := newEvent(t, "ord_1", "Reserved")
	held := domain.HeldReservation{SKU: "playstation-5", ID: "res_1"}

	if _, err := store.Record(ctx, before, reserved(t, before, held), []outbox.Event{dup, dup}); err == nil {
		t.Fatal("Record succeeded with a duplicate event id")
	}

	assertCount(t, ctx, pool, `SELECT count(*) FROM order_sagas WHERE version = 0 AND current_step = 'reserve_inventory'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM orders WHERE status = 'pending'`, 1)
	assertCount(t, ctx, pool, `SELECT count(*) FROM order_saga_reservations`, 0)
	assertCount(t, ctx, pool, `SELECT count(*) FROM outbox_events`, 0)
}
