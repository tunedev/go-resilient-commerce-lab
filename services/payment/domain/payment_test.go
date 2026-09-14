package domain_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/tunedev/go-resilient-commerce-lab/services/payment/domain"
)

func TestLegalTransitions(t *testing.T) {
	legal := []struct{ from, to domain.Status }{
		{domain.StatusProcessing, domain.StatusSucceeded},
		{domain.StatusProcessing, domain.StatusFailed},
		{domain.StatusProcessing, domain.StatusUnknown},
		{domain.StatusUnknown, domain.StatusReconciling},
		{domain.StatusUnknown, domain.StatusManualReview},
		{domain.StatusReconciling, domain.StatusSucceeded},
		{domain.StatusReconciling, domain.StatusFailed},
		{domain.StatusReconciling, domain.StatusUnknown},
		{domain.StatusReconciling, domain.StatusManualReview},
	}

	for _, tc := range legal {
		t.Run(string(tc.from)+"_to_"+string(tc.to), func(t *testing.T) {
			p := domain.Payment{Status: tc.from}
			if !p.CanTransitionTo(tc.to) {
				t.Errorf("%s -> %s rejected, want allowed", tc.from, tc.to)
			}
		})
	}
}

func TestIllegalTransitions(t *testing.T) {
	illegal := []struct{ from, to domain.Status }{
		{domain.StatusUnknown, domain.StatusSucceeded},
		{domain.StatusUnknown, domain.StatusFailed},
		{domain.StatusProcessing, domain.StatusReconciling},
		{domain.StatusProcessing, domain.StatusManualReview},
		{domain.StatusSucceeded, domain.StatusFailed},
		{domain.StatusSucceeded, domain.StatusReconciling},
		{domain.StatusFailed, domain.StatusSucceeded},
		{domain.StatusFailed, domain.StatusReconciling},
		{domain.StatusManualReview, domain.StatusSucceeded},
		{domain.StatusManualReview, domain.StatusFailed},
		{domain.StatusProcessing, domain.StatusProcessing},
	}

	for _, tc := range illegal {
		t.Run(string(tc.from)+"_to_"+string(tc.to), func(t *testing.T) {
			p := domain.Payment{Status: tc.from}
			if p.CanTransitionTo(tc.to) {
				t.Errorf("%s -> %s allowed, want rejected", tc.from, tc.to)
			}
		})
	}
}

func TestAnUnknownPaymentCannotSettleWithoutReconciling(t *testing.T) {
	p := domain.Payment{Status: domain.StatusUnknown}

	if p.CanTransitionTo(domain.StatusSucceeded) {
		t.Error("unknown -> succeeded allowed: an unknown payment must be reconciled " +
			"against the provider before it can be called settled")
	}
	if p.CanTransitionTo(domain.StatusFailed) {
		t.Error("unknown -> failed allowed: an unknown payment must be reconciled " +
			"against the provider before it can be called settled")
	}
}

func TestPredecessorsOfSucceededAndFailedExcludeUnknown(t *testing.T) {
	want := []domain.Status{domain.StatusProcessing, domain.StatusReconciling}

	if got := domain.PredecessorsOf(domain.StatusSucceeded); !slices.Equal(got, want) {
		t.Errorf("PredecessorsOf(succeeded) = %v, want %v", got, want)
	}
	if got := domain.PredecessorsOf(domain.StatusFailed); !slices.Equal(got, want) {
		t.Errorf("PredecessorsOf(failed) = %v, want %v", got, want)
	}
}

func TestPredecessorsOfReconcilingIsOnlyUnknown(t *testing.T) {
	want := []domain.Status{domain.StatusUnknown}

	if got := domain.PredecessorsOf(domain.StatusReconciling); !slices.Equal(got, want) {
		t.Errorf("PredecessorsOf(reconciling) = %v, want %v", got, want)
	}
}

func TestPredecessorsOfAStatusNothingTransitionsToIsEmpty(t *testing.T) {
	if got := domain.PredecessorsOf(domain.StatusProcessing); len(got) != 0 {
		t.Errorf("PredecessorsOf(processing) = %v, want empty", got)
	}
}

func TestTransitionToUpdatesStatus(t *testing.T) {
	p := &domain.Payment{Status: domain.StatusProcessing}

	if err := p.TransitionTo(domain.StatusSucceeded); err != nil {
		t.Fatalf("TransitionTo: %v", err)
	}
	if p.Status != domain.StatusSucceeded {
		t.Errorf("Status = %q, want %q", p.Status, domain.StatusSucceeded)
	}
}

func TestTransitionToRejectsIllegalEdge(t *testing.T) {
	p := &domain.Payment{Status: domain.StatusUnknown}

	err := p.TransitionTo(domain.StatusFailed)
	if !errors.Is(err, domain.ErrIllegalTransition) {
		t.Fatalf("err = %v, want ErrIllegalTransition", err)
	}
	if p.Status != domain.StatusUnknown {
		t.Errorf("Status changed to %q on a rejected transition", p.Status)
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name            string
		orderID         string
		currency        string
		paymentMethodID string
		idempotencyKey  string
		amountMinor     int64
		want            error
	}{
		{"valid", "order_1", "USD", "pm_1", "key_1", 100, nil},
		{"no order id", "", "USD", "pm_1", "key_1", 100, domain.ErrMissingOrderID},
		{"no currency", "order_1", "", "pm_1", "key_1", 100, domain.ErrMissingCurrency},
		{"no payment method id", "order_1", "USD", "", "key_1", 100, domain.ErrMissingPaymentMethodID},
		{"no idempotency key", "order_1", "USD", "pm_1", "", 100, domain.ErrMissingIdempotencyKey},
		{"zero amount", "order_1", "USD", "pm_1", "key_1", 0, domain.ErrInvalidAmount},
		{"negative amount", "order_1", "USD", "pm_1", "key_1", -100, domain.ErrInvalidAmount},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := domain.Validate(tc.orderID, tc.currency, tc.paymentMethodID, tc.idempotencyKey, tc.amountMinor)
			if !errors.Is(err, tc.want) {
				t.Errorf("Validate = %v, want %v", err, tc.want)
			}
		})
	}
}
