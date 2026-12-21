package app

import (
	"context"
	"time"

	"github.com/tunedev/go-resilient-commerce-lab/internal/outbox"
	"github.com/tunedev/go-resilient-commerce-lab/services/inventory/domain"
)

// ReservationCommittedPayload is the InventoryReservationCommitted event body.
type ReservationCommittedPayload struct {
	ReservationID string `json:"reservation_id"`
}

// ReservationReleasedPayload is the InventoryReservationReleased event body.
type ReservationReleasedPayload struct {
	ReservationID string `json:"reservation_id"`
}

// Manage commits, releases and extends existing reservations, and reads and
// adjusts stock levels.
type Manage struct {
	store InventoryStore
	ttl   time.Duration
}

// NewManage builds the use case. ttl is how far past now Extend moves a
// reservation's expiry.
func NewManage(store InventoryStore, ttl time.Duration) *Manage {
	return &Manage{store: store, ttl: ttl}
}

// Commit moves the reservation's quantity out of reserved stock permanently.
// An already committed reservation is returned as is. Returns
// domain.ErrIllegalTransition when the reservation is released or expired.
func (uc *Manage) Commit(ctx context.Context, id string) (domain.Reservation, error) {
	event, err := outbox.NewEvent("reservation", id, "InventoryReservationCommitted",
		ReservationCommittedPayload{ReservationID: id})
	if err != nil {
		return domain.Reservation{}, err
	}
	return uc.store.Commit(ctx, id, []outbox.Event{event})
}

// Release returns the reservation's quantity to available stock. An already
// released reservation is returned as is. Returns domain.ErrIllegalTransition
// when the reservation is committed or expired.
func (uc *Manage) Release(ctx context.Context, id string) (domain.Reservation, error) {
	event, err := outbox.NewEvent("reservation", id, "InventoryReservationReleased",
		ReservationReleasedPayload{ReservationID: id})
	if err != nil {
		return domain.Reservation{}, err
	}
	return uc.store.Release(ctx, id, []outbox.Event{event})
}

// Extend pushes a reserved reservation's expiry to at least now + ttl.
// Returns domain.ErrIllegalTransition when the reservation is not reserved.
func (uc *Manage) Extend(ctx context.Context, id string) (domain.Reservation, error) {
	return uc.store.Extend(ctx, id, uc.ttl)
}

// GetItem returns the stock record for sku.
func (uc *Manage) GetItem(ctx context.Context, sku string) (domain.Item, error) {
	return uc.store.GetItem(ctx, sku)
}

// SetStock sets the available quantity for sku.
func (uc *Manage) SetStock(ctx context.Context, sku string, quantity int) (domain.Item, error) {
	return uc.store.SetStock(ctx, sku, quantity)
}
