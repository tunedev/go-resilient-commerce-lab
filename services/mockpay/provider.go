// Package mockpay is an in-memory mock payment provider. Six magic
// payment_method_id values select six behaviours, so a scenario or a test
// can choose exactly what the provider does without any shared mutable
// configuration.
package mockpay

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

// chargeStatus is the outcome of a charge attempt.
type chargeStatus string

const (
	statusSucceeded chargeStatus = "succeeded"
	statusDeclined  chargeStatus = "declined"
)

// The magic payment_method_id values that select the provider's behaviour.
const (
	pmOK               = "pm_ok"
	pmDecline          = "pm_decline"
	pmTimeoutCharged   = "pm_timeout_charged"
	pmTimeoutUncharged = "pm_timeout_uncharged"
	pmDown             = "pm_down"
	pmSlow             = "pm_slow_3s"
)

var (
	errUnknownPaymentMethod = errors.New("unknown payment method")
	errProviderUnavailable  = errors.New("provider unavailable")
)

// chargeResult is what a charge attempt returns to its caller, recorded or not.
type chargeResult struct {
	id     string
	status chargeStatus
}

// Provider holds every charge ever recorded, keyed by idempotency_key. It
// has no database: state lives in memory behind mu.
type Provider struct {
	// HangFor is how long pm_timeout_charged and pm_timeout_uncharged sleep
	// before responding.
	HangFor time.Duration
	// SlowFor is how long pm_slow_3s sleeps before succeeding.
	SlowFor time.Duration

	mu         sync.Mutex
	charges    map[string]chargeResult // idempotency_key -> charge
	declines   map[string]chargeResult // idempotency_key -> decline, kept out of charges so GET /charges/{key} still reports not found
	postCounts map[string]int          // idempotency_key -> POST /charges count
}

// New builds a Provider with the default hang and slow durations.
func New() *Provider {
	return &Provider{
		HangFor:    30 * time.Second,
		SlowFor:    3 * time.Second,
		charges:    make(map[string]chargeResult),
		declines:   make(map[string]chargeResult),
		postCounts: make(map[string]int),
	}
}

// charge processes one POST /charges attempt. A repeat under a key that
// already has a recorded charge returns that charge without re-running the
// payment method's behaviour; postCounts still increments so admin stats can
// prove a reconciler never re-charged. Cancelling ctx while a charge is
// already recorded does not remove it: a real provider that has taken money
// does not give it back because the caller hung up.
func (p *Provider) charge(ctx context.Context, idempotencyKey, paymentMethodID string) (chargeResult, error) {
	p.mu.Lock()
	p.postCounts[idempotencyKey]++
	existing, ok := p.charges[idempotencyKey]
	p.mu.Unlock()
	if ok {
		return existing, nil
	}

	switch paymentMethodID {
	case pmOK:
		return p.record(idempotencyKey, statusSucceeded), nil
	case pmDecline:
		return p.recordDecline(idempotencyKey), nil
	case pmTimeoutCharged:
		result := p.record(idempotencyKey, statusSucceeded)
		if err := sleep(ctx, p.HangFor); err != nil {
			return chargeResult{}, err
		}
		return result, nil
	case pmTimeoutUncharged:
		if err := sleep(ctx, p.HangFor); err != nil {
			return chargeResult{}, err
		}
		return chargeResult{}, errProviderUnavailable
	case pmDown:
		return chargeResult{}, errProviderUnavailable
	case pmSlow:
		result := p.record(idempotencyKey, statusSucceeded)
		if err := sleep(ctx, p.SlowFor); err != nil {
			return chargeResult{}, err
		}
		return result, nil
	default:
		return chargeResult{}, errUnknownPaymentMethod
	}
}

// record returns the charge already stored under idempotencyKey, or creates
// and stores one. The check and the write happen under one lock hold, so two
// concurrent calls for the same key cannot each mint a distinct charge_id.
func (p *Provider) record(idempotencyKey string, status chargeStatus) chargeResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing, ok := p.charges[idempotencyKey]; ok {
		return existing
	}
	result := chargeResult{id: newChargeID(), status: status}
	p.charges[idempotencyKey] = result
	return result
}

// recordDecline returns the decline already stored under idempotencyKey, or
// creates and stores one, so a repeat POST under one key returns the same
// charge_id instead of minting a fresh one. Declines live apart from charges:
// no money moved, so findCharge must keep reporting not found for this key.
func (p *Provider) recordDecline(idempotencyKey string) chargeResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing, ok := p.declines[idempotencyKey]; ok {
		return existing
	}
	result := chargeResult{id: newChargeID(), status: statusDeclined}
	p.declines[idempotencyKey] = result
	return result
}

// findCharge looks up the charge recorded under idempotencyKey, if any.
func (p *Provider) findCharge(idempotencyKey string) (chargeResult, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	result, ok := p.charges[idempotencyKey]
	return result, ok
}

// postCount reports how many POST /charges attempts idempotencyKey has seen.
func (p *Provider) postCount(idempotencyKey string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.postCounts[idempotencyKey]
}

// sleep waits for d, or returns ctx's error early if ctx is cancelled first.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newChargeID() string {
	return "ch_" + uuid.NewString()
}
