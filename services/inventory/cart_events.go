package main

import (
	"context"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
)

func insertStockAdjustedOutbox(ctx context.Context, q *inventorydb.Queries, storeID, productID string, stock stockLevel, id uuid.UUID, reason string, delta int64) error {
	env, err := events.NewStockAdjusted(storeID, productID, stock.Version, events.StockAdjustedData{
		ReservationID: id,
		Reason:        reason,
		QuantityDelta: delta,
		AvailableQty:  stock.Available,
	}, telemetry.CorrelationID(ctx), time.Now())
	if err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingStockAdjusted)
}

func insertReservationReleasedOutbox(ctx context.Context, q *inventorydb.Queries, storeID, productID string, stock stockLevel, id uuid.UUID, qty int64) error {
	env, err := events.NewReservationReleased(storeID, productID, stock.Version, id, qty, stock.Available, telemetry.CorrelationID(ctx), time.Now())
	if err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingReservationReleased)
}
