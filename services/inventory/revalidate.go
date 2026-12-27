package main

import (
	"context"
	"slices"

	"blinkut/internal/events"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

// Outcomes of a location change for one reservation (Flow 02 §2.8).
const (
	lineRetained    = "RETAINED"
	lineMigrated    = "MIGRATED"
	lineUnavailable = "UNAVAILABLE"
	lineUnchanged   = "UNCHANGED" // Payment has started.
)

type revalidatedLine struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	ProductID     string    `json:"product_id"`
	Status        string    `json:"status"`
	StoreID       *string   `json:"store_id"`
}

// revalidate rechecks the customer's reservations against a new location, one
// transaction each. A failure stops with 503; a retry finds the finished lines
// already settled.
func (h *cartHandler) revalidate(c fiber.Ctx) error {
	var req struct {
		Latitude  *float64 `json:"latitude"`
		Longitude *float64 `json:"longitude"`
	}
	if err := service.DecodeStrictJSON(c.Body(), &req); err != nil || req.Latitude == nil || req.Longitude == nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	at := geodiscovery.Coordinate{Latitude: *req.Latitude, Longitude: *req.Longitude}
	if !at.Valid() {
		return respondError(c, service.ErrInvalidRequest)
	}
	ctx := c.Context()
	owner := customerID(c)
	// Resolved before any stock changes: without it, nothing changes.
	stores, err := h.stores.serving(ctx, at)
	if err != nil {
		return respondError(c, err)
	}
	rows, err := inventorydb.New(h.pool).ListCartReservations(resilience.ReadOnly(ctx), postgres.UUID(owner))
	if err != nil {
		return respondError(c, err)
	}
	items := make([]revalidatedLine, 0, len(rows))
	for _, row := range rows {
		var line *revalidatedLine
		var didExpire, didRelease bool
		if err := withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
			didExpire, didRelease = false, false
			var err error
			line, didExpire, didRelease, err = revalidateTx(ctx, q, row.ID.Bytes, owner, stores)
			return err
		}); err != nil {
			h.metrics.recordStockError(ctx, err)
			return respondError(c, err)
		}
		if didExpire {
			h.metrics.expired.Add(ctx, 1)
		}
		if didRelease {
			h.metrics.released.Add(ctx, 1)
		}
		if line != nil {
			items = append(items, *line)
		}
	}
	return c.JSON(fiber.Map{"items": items})
}

// revalidateTx settles one reservation against stores, nearest first. A nil
// line means the reservation is no longer live.
func revalidateTx(ctx context.Context, q *inventorydb.Queries, id, owner uuid.UUID, stores []string) (*revalidatedLine, bool, bool, error) {
	res, err := lockOwnedReservation(ctx, q, id, owner)
	if err != nil {
		return nil, false, false, err
	}
	line := &revalidatedLine{ReservationID: id, ProductID: res.ProductID, StoreID: &res.StoreID}
	switch {
	case res.Status == "PAYMENT_PENDING":
		line.Status = lineUnchanged
		return line, false, false, nil
	case res.Status != "ACTIVE":
		return nil, false, false, nil
	case res.ActiveOverdue:
		expired, err := expireReservationResult(ctx, q, id, true)
		return nil, expired, false, err
	case slices.Contains(stores, res.StoreID):
		line.Status = lineRetained
		return line, false, false, nil
	}

	// Lock every row that may take part in key order, then choose by distance.
	rows, err := q.LockStocksForMove(ctx, inventorydb.LockStocksForMoveParams{
		ProductID: res.ProductID, StoreIds: append(slices.Clone(stores), res.StoreID),
	})
	if err != nil {
		return nil, false, false, err
	}
	available := make(map[string]int64, len(rows))
	for _, row := range rows {
		available[row.StoreID] = row.Available
	}
	// Waiting for those rows may have outlasted the reservation.
	if expired, err := expireReservationResult(ctx, q, id, true); err != nil || expired {
		return nil, expired, false, err
	}
	i := slices.IndexFunc(stores, func(store string) bool { return available[store] >= res.Qty })
	if i < 0 {
		line.Status, line.StoreID = lineUnavailable, nil
		released, err := releaseReservation(ctx, q, id)
		return line, false, released, err
	}
	line.Status, line.StoreID = lineMigrated, &stores[i]
	return line, false, false, moveReservation(ctx, q, res, stores[i])
}

// moveReservation requires the caller to have locked an unexpired ACTIVE
// reservation and both stock rows. It writes no release event: the units stay
// reserved, at another store.
func moveReservation(ctx context.Context, q *inventorydb.Queries, res inventorydb.LockOwnedReservationRow, destination string) error {
	taken, err := reserveStock(ctx, q, destination, res.ProductID, res.Qty)
	if err != nil {
		return err
	}
	returned, err := returnStock(ctx, q, res.StoreID, res.ProductID, res.Qty)
	if err != nil {
		return err
	}
	moved, err := q.MoveReservation(ctx, inventorydb.MoveReservationParams{ID: res.ID, Source: res.StoreID, Destination: destination})
	if err != nil {
		return err
	}
	if moved != 1 {
		return errReservationConflict // Roll the stock changes back.
	}
	if err := insertStockAdjustedOutbox(ctx, q, res.StoreID, res.ProductID, returned, res.ID.Bytes, events.MigrationSource, res.Qty); err != nil {
		return err
	}
	return insertStockAdjustedOutbox(ctx, q, destination, res.ProductID, taken, res.ID.Bytes, events.MigrationDestination, -res.Qty)
}
