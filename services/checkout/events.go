package main

import (
	"context"
	"encoding/json"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

func insertOrderConfirmedOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder) error {
	attempt := uuid.UUID(o.FulfillingAttemptID.Bytes)
	env, err := events.NewOrderConfirmed(o.EventVersion, events.OrderEventData{
		OrderID: o.ID.Bytes, UserID: o.UserID.Bytes, ReservationID: o.ReservationID.Bytes,
		PaymentAttemptID: &attempt, StoreID: o.StoreID.String, ProductID: o.ProductID.String,
		ProductName: o.ProductName.String, Qty: o.Qty.Int64, UnitPrice: o.UnitPrice.Int64,
		Amount: o.Amount.Int64, Currency: o.Currency,
	}, telemetry.CorrelationID(ctx), o.ConfirmedAt.Time)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderConfirmed)
}

func insertOrderCreatedOutbox(ctx context.Context, q *checkoutdb.Queries, orderID, userID, reservationID uuid.UUID, version int64, snap orderSnapshot, corrID string, now time.Time) error {
	env, err := events.NewOrderCreated(version, events.OrderEventData{
		OrderID:       orderID,
		UserID:        userID,
		ReservationID: reservationID,
		StoreID:       snap.StoreID,
		ProductID:     snap.ProductID,
		ProductName:   snap.ProductName,
		Qty:           snap.Qty,
		UnitPrice:     snap.UnitPrice,
		Amount:        snap.Amount,
		Currency:      snap.Currency,
	}, corrID, now)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderCreated)
}

func insertCheckoutOutbox(ctx context.Context, q *checkoutdb.Queries, env events.Envelope, routingKey string) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, checkoutdb.InsertOutboxEventParams{
		EventID:          pgUUID(env.EventID),
		AggregateType:    env.AggregateType,
		AggregateID:      env.AggregateID,
		AggregateVersion: env.AggregateVersion,
		EventType:        env.EventType,
		RoutingKey:       routingKey,
		Payload:          payload,
	})
}
