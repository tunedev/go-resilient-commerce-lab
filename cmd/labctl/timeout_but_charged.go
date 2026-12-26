package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

func init() {
	register(scenario{
		name:        "timeout-but-charged",
		description: "a charge that times out but succeeded keeps its stock held and ends confirmed, charged once",
		service:     "order",
		run:         runTimeoutButCharged,
	})
}

func runTimeoutButCharged(ctx context.Context, env environment) error {
	orders := newOrderClient(env.orderBaseURL)
	inventory := newInventoryClient(env.inventoryBaseURL)
	provider := newProviderClient(env.providerBaseURL)
	if err := orders.waitReady(ctx, 60*time.Second); err != nil {
		return err
	}
	if err := stockItem(ctx, inventory, orderFlowSKU, 1); err != nil {
		return err
	}

	id, err := placeOrder(ctx, orders, orderFlowSKU, "pm_timeout_charged")
	if err != nil {
		return err
	}
	parked, err := waitForOrderStatus(ctx, orders, id, "awaiting_reconciliation", orderFlowTimeout)
	if err != nil {
		return err
	}
	if err := assertStock(ctx, inventory, orderFlowSKU, 0, 1); err != nil {
		return fmt.Errorf("while awaiting reconciliation: %w", err)
	}
	if err := waitForParkedSaga(ctx, orders, orderFlowTimeout); err != nil {
		return err
	}

	settled, err := waitForOrderStatus(ctx, orders, id, "confirmed", 30*time.Second)
	history := mergeHistory(parked, settled)
	fmt.Printf("pm_timeout_charged: %v\n", history)
	if err != nil {
		return err
	}
	if err := assertStock(ctx, inventory, orderFlowSKU, 0, 0); err != nil {
		return err
	}
	return assertChargedOnce(ctx, orders, provider, id)
}

func assertChargedOnce(ctx context.Context, orders *orderClient, provider *providerClient, orderID string) error {
	view, err := getOrderView(ctx, orders, orderID)
	if err != nil {
		return err
	}
	count, err := provider.postCharges(ctx, view.SagaID+":start_payment")
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("provider saw %d charges for %s:start_payment, want 1", count, view.SagaID)
	}
	fmt.Printf("provider charges for %s:start_payment: %d\n", view.SagaID, count)
	return nil
}

// waitForParkedSaga polls the order service's /metrics until saga_active
// reports a saga in the await_payment step.
func waitForParkedSaga(ctx context.Context, orders *orderClient, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		text, err := orders.metrics(ctx)
		if err != nil {
			return err
		}
		if hasParkedSaga(text) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("saga_active never showed saga_step=await_payment within %s", timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(orderPollEvery):
		}
	}
}

// hasParkedSaga reports whether a saga_active sample for the await_payment
// step has a value above zero.
func hasParkedSaga(metrics string) bool {
	for _, line := range strings.Split(metrics, "\n") {
		if !strings.HasPrefix(line, "saga_active{") || !strings.Contains(line, `saga_step="await_payment"`) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[len(fields)-1] != "0" {
			return true
		}
	}
	return false
}

// mergeHistory joins two status histories, dropping the repeated boundary.
func mergeHistory(first, second []string) []string {
	merged := append([]string(nil), first...)
	for _, s := range second {
		merged = appendDistinct(merged, s)
	}
	return merged
}
