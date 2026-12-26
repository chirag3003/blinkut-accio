package main

import (
	"context"
	"encoding/json"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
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

func insertRefundInitiatedOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt) error {
	env, err := events.NewRefundInitiated(o.EventVersion, attemptEventData(o, a), telemetry.CorrelationID(ctx), a.RefundRequestedAt.Time)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingRefundInitiated)
}

func insertRefundCompletedOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt) error {
	data := attemptEventData(o, a)
	data.RefundID = &a.RefundID.String
	env, err := events.NewRefundCompleted(o.EventVersion, data, telemetry.CorrelationID(ctx), a.RefundedAt.Time)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingRefundCompleted)
}

// orderEventData describes an order that no single attempt closed.
func orderEventData(o checkoutdb.CheckoutOrder) events.OrderEventData {
	return events.OrderEventData{
		OrderID: o.ID.Bytes, UserID: o.UserID.Bytes, ReservationID: o.ReservationID.Bytes,
		StoreID: o.StoreID.String, ProductID: o.ProductID.String, ProductName: o.ProductName.String,
		Qty: o.Qty.Int64, UnitPrice: o.UnitPrice.Int64, Amount: o.Amount.Int64, Currency: o.Currency,
	}
}

// attemptEventData describes one attempt by its own snapshot, which a retry
// may have replaced on the order.
func attemptEventData(o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt) events.OrderEventData {
	attempt := uuid.UUID(a.ID.Bytes)
	return events.OrderEventData{
		OrderID: o.ID.Bytes, UserID: o.UserID.Bytes, ReservationID: a.ReservationID.Bytes,
		PaymentAttemptID: &attempt, StoreID: a.StoreID.String, ProductID: a.ProductID.String,
		ProductName: a.ProductName.String, Qty: a.Qty.Int64, UnitPrice: a.UnitPrice.Int64,
		Amount: a.Amount.Int64, Currency: a.Currency,
	}
}

func insertCheckoutOutbox(ctx context.Context, q *checkoutdb.Queries, env events.Envelope, routingKey string) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, checkoutdb.InsertOutboxEventParams{
		EventID:          postgres.UUID(env.EventID),
		AggregateType:    env.AggregateType,
		AggregateID:      env.AggregateID,
		AggregateVersion: env.AggregateVersion,
		EventType:        env.EventType,
		RoutingKey:       routingKey,
		Payload:          payload,
	})
}
