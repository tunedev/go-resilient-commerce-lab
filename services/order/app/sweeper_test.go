package app_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/app"
	"github.com/tunedev/go-resilient-commerce-lab/services/order/domain"
)

type claimFake struct {
	mu      sync.Mutex
	batches [][]domain.Saga
	err     error
	limit   int
	lease   time.Duration
}

func (f *claimFake) ClaimDue(_ context.Context, lease time.Duration, limit int) ([]domain.Saga, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lease, f.limit = lease, limit
	if f.err != nil {
		return nil, f.err
	}
	if len(f.batches) == 0 {
		return nil, nil
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return b, nil
}

func (f *claimFake) Record(context.Context, domain.Saga, domain.Transition, []outbox.Event) (domain.Saga, error) {
	return domain.Saga{}, nil
}

type stepFake struct {
	mu      sync.Mutex
	stepped []string
	failOn  string
}

func (f *stepFake) Step(_ context.Context, s domain.Saga) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stepped = append(f.stepped, s.ID)
	if s.ID == f.failOn {
		return errors.New("step failed")
	}
	return nil
}

func (f *stepFake) ids() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.stepped...)
}

func newSweeper(store app.SagaStore, st app.Stepper) *app.SagaSweeper {
	return app.NewSagaSweeper(store, st, slog.New(slog.NewTextHandler(io.Discard, nil)),
		app.SagaSweeperOptions{Interval: 5 * time.Millisecond, Lease: 30 * time.Second, BatchSize: 7})
}

func TestSweepOnceStepsEveryClaimedSaga(t *testing.T) {
	store := &claimFake{batches: [][]domain.Saga{{{ID: "a"}, {ID: "b"}, {ID: "c"}}}}
	st := &stepFake{}

	n, err := newSweeper(store, st).SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if n != 3 || len(st.ids()) != 3 {
		t.Fatalf("stepped %d (%v), want 3", n, st.ids())
	}
	if store.limit != 7 || store.lease != 30*time.Second {
		t.Errorf("claimed with lease %v limit %d, want 30s and 7", store.lease, store.limit)
	}
}

func TestSweepOnceContinuesPastAFailingSaga(t *testing.T) {
	store := &claimFake{batches: [][]domain.Saga{{{ID: "a"}, {ID: "bad"}, {ID: "c"}}}}
	st := &stepFake{failOn: "bad"}

	n, err := newSweeper(store, st).SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if got := st.ids(); len(got) != 3 || got[2] != "c" {
		t.Fatalf("stepped %v, want a, bad, c", got)
	}
	if n != 2 {
		t.Errorf("returned %d, want 2 successful steps", n)
	}
}

func TestSweepOnceReturnsClaimError(t *testing.T) {
	store := &claimFake{err: errors.New("db down")}

	if _, err := newSweeper(store, &stepFake{}).SweepOnce(context.Background()); err == nil {
		t.Fatal("SweepOnce hid a claim error")
	}
}

func TestRunSurvivesAFailingBatchAndStopsOnCancel(t *testing.T) {
	store := &claimFake{err: errors.New("db down")}
	st := &stepFake{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- newSweeper(store, st).Run(ctx) }()

	time.Sleep(30 * time.Millisecond)
	store.mu.Lock()
	store.err = nil
	store.batches = [][]domain.Saga{{{ID: "late"}}}
	store.mu.Unlock()

	deadline := time.After(2 * time.Second)
	for len(st.ids()) == 0 {
		select {
		case <-deadline:
			t.Fatal("Run never stepped a saga after a failing batch")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil on cancel", err)
	}
}
