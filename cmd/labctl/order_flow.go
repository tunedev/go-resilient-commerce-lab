package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const (
	orderFlowSKU     = "switch-2"
	orderPollEvery   = 100 * time.Millisecond
	orderFlowTimeout = 15 * time.Second
)

func init() {
	register(scenario{
		name:        "order-flow",
		description: "a good card confirms the order and a declined card cancels it, each leaving stock consistent",
		service:     "order",
		run:         runOrderFlow,
	})
}

type orderView struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	SagaID  string `json:"saga_id"`
}

type stockView struct {
	Available int `json:"available_quantity"`
	Reserved  int `json:"reserved_quantity"`
}

func runOrderFlow(ctx context.Context, env environment) error {
	orders := newOrderClient(env.orderBaseURL)
	inventory := newInventoryClient(env.inventoryBaseURL)
	if err := orders.waitReady(ctx, 60*time.Second); err != nil {
		return err
	}
	if err := stockItem(ctx, inventory, orderFlowSKU, 2); err != nil {
		return err
	}

	if err := orderAndExpect(ctx, orders, inventory, "pm_ok", "confirmed"); err != nil {
		return err
	}
	return orderAndExpect(ctx, orders, inventory, "pm_decline", "cancelled")
}

// orderAndExpect places one order and asserts it ends in want with one unit of
// stock left available and none reserved.
func orderAndExpect(ctx context.Context, orders *orderClient, inventory *inventoryClient, paymentMethod, want string) error {
	id, err := placeOrder(ctx, orders, orderFlowSKU, paymentMethod)
	if err != nil {
		return err
	}
	history, err := waitForOrderStatus(ctx, orders, id, want, orderFlowTimeout)
	fmt.Printf("%s: %v\n", paymentMethod, history)
	if err != nil {
		return err
	}
	return assertStock(ctx, inventory, orderFlowSKU, 1, 0)
}

func placeOrder(ctx context.Context, orders *orderClient, sku, paymentMethod string) (string, error) {
	body := map[string]any{
		"customer_id":       "cust_lab",
		"payment_method_id": paymentMethod,
		"items":             []map[string]any{{"sku": sku, "quantity": 1}},
	}
	key := fmt.Sprintf("order-flow-%s-%d", paymentMethod, time.Now().UnixNano())
	resp, err := orders.createOrder(ctx, key, body)
	if err != nil {
		return "", err
	}
	if resp.Status != http.StatusAccepted {
		return "", fmt.Errorf("POST /orders returned %d: %s", resp.Status, resp.Body)
	}
	var created createOrderResult
	if err := json.Unmarshal(resp.Body, &created); err != nil {
		return "", fmt.Errorf("parse create response: %w", err)
	}
	return created.OrderID, nil
}

func stockItem(ctx context.Context, inventory *inventoryClient, sku string, quantity int) error {
	resp, err := inventory.setStock(ctx, sku, quantity)
	if err != nil {
		return err
	}
	if resp.Status != http.StatusOK {
		return fmt.Errorf("PUT /inventory/items/%s returned %d: %s", sku, resp.Status, resp.Body)
	}
	return nil
}

func assertStock(ctx context.Context, inventory *inventoryClient, sku string, available, reserved int) error {
	resp, err := inventory.getItem(ctx, sku)
	if err != nil {
		return err
	}
	if resp.Status != http.StatusOK {
		return fmt.Errorf("GET /inventory/items/%s returned %d: %s", sku, resp.Status, resp.Body)
	}
	var got stockView
	if err := json.Unmarshal(resp.Body, &got); err != nil {
		return fmt.Errorf("parse stock: %w", err)
	}
	if got.Available != available || got.Reserved != reserved {
		return fmt.Errorf("%s stock is available=%d reserved=%d, want available=%d reserved=%d",
			sku, got.Available, got.Reserved, available, reserved)
	}
	return nil
}

func getOrderView(ctx context.Context, c *orderClient, id string) (orderView, error) {
	resp, err := c.getOrder(ctx, id)
	if err != nil {
		return orderView{}, err
	}
	if resp.Status != http.StatusOK {
		return orderView{}, fmt.Errorf("GET /orders/%s returned %d: %s", id, resp.Status, resp.Body)
	}
	var view orderView
	if err := json.Unmarshal(resp.Body, &view); err != nil {
		return orderView{}, fmt.Errorf("parse order: %w", err)
	}
	return view, nil
}

// waitForOrderStatus polls GET /orders/{id} every 100ms until status is want
// or timeout passes, returning every distinct status it saw, in order.
func waitForOrderStatus(ctx context.Context, c *orderClient, id, want string, timeout time.Duration) ([]string, error) {
	var seen []string
	deadline := time.Now().Add(timeout)
	for {
		view, err := getOrderView(ctx, c, id)
		if err != nil {
			return seen, err
		}
		seen = appendDistinct(seen, view.Status)
		if view.Status == want {
			return seen, nil
		}
		if time.Now().After(deadline) {
			return seen, fmt.Errorf("order %s did not reach %s within %s; saw %v", id, want, timeout, seen)
		}
		select {
		case <-ctx.Done():
			return seen, ctx.Err()
		case <-time.After(orderPollEvery):
		}
	}
}

// appendDistinct appends s unless it repeats the last element.
func appendDistinct(seen []string, s string) []string {
	if len(seen) > 0 && seen[len(seen)-1] == s {
		return seen
	}
	return append(seen, s)
}
