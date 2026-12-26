package main

import (
	"context"
	"encoding/json"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
)

// Every function here writes to the outbox of the caller's transaction.
// version and available must be the values returned by its stock update.

func insertStockInitializedOutbox(ctx context.Context, q *inventorydb.Queries, storeID, productID string, version, available int64, corrID string, now time.Time) error {
	env, err := events.NewStockInitialized(storeID, productID, version, available, corrID, now)
	if err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingStockInitialized)
}

func insertInventoryOutbox(ctx context.Context, q *inventorydb.Queries, env events.Envelope, routingKey string) error {
	row, err := outboxRow(env, routingKey)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, row)
}

// outboxRow is the envelope and the columns the relay reads.
func outboxRow(env events.Envelope, routingKey string) (inventorydb.InsertOutboxEventParams, error) {
	payload, err := json.Marshal(env)
	return inventorydb.InsertOutboxEventParams{
		EventID:          postgres.UUID(env.EventID),
		AggregateType:    env.AggregateType,
		AggregateID:      env.AggregateID,
		AggregateVersion: env.AggregateVersion,
		EventType:        env.EventType,
		RoutingKey:       routingKey,
		Payload:          payload,
	}, err
}

func insertStockReservedOutbox(ctx context.Context, q *inventorydb.Queries, storeID, productID string, stock stockLevel, reservationID uuid.UUID, qty int64, corrID string, now time.Time) error {
	env, err := events.NewStockReserved(storeID, productID, stock.Version, reservationID, qty, stock.Available, corrID, now)
	if err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingStockReserved)
}

func insertReservationExpiredOutbox(ctx context.Context, q *inventorydb.Queries, storeID, productID string, stock stockLevel, reservationID uuid.UUID, qty int64, corrID string, now time.Time) error {
	env, err := events.NewReservationExpired(storeID, productID, stock.Version, reservationID, qty, stock.Available, corrID, now)
	if err != nil {
		return err
	}
	return insertInventoryOutbox(ctx, q, env, events.RoutingReservationExpired)
}
