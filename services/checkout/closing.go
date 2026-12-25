package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
)

const (
	reservationExpired  = "ReservationExpired"
	reservationReleased = "ReservationReleased"
)

var contradictions, _ = otel.Meter("blinkut").Int64Counter("checkout.reservation.contradictions")

// flagContradiction reports a sale whose reservation Inventory also says ended.
// The confirmation stands.
func flagContradiction(ctx context.Context, orderID uuid.UUID, eventType string) {
	contradictions.Add(ctx, 1)
	telemetry.Logger(ctx).Error("reservation ended for a confirmed order", "order_id", orderID, "event_type", eventType)
}

// reservationEnd is a reservation event that ends an order's hold.
type reservationEnd struct {
	eventID, reservationID uuid.UUID
	eventType              string
	correlationID          string
}

// applyReservationEnd records the outcome and closes a retryable order. It does
// nothing for a redelivery. An initiating or pending order is left to its saga,
// which gets Inventory's answer; if that leaves the order retryable, the saga
// finds the recorded outcome. It reports a confirmed order, which the event
// contradicts.
func applyReservationEnd(ctx context.Context, q *checkoutdb.Queries, e reservationEnd) (contradicted uuid.UUID, err error) {
	// Recorded before the order is locked: a saga making the order retryable
	// either sees the row or holds a lock that we wait for.
	n, err := q.RecordReservationEnd(ctx, checkoutdb.RecordReservationEndParams{
		EventID: pgUUID(e.eventID), ReservationID: pgUUID(e.reservationID), EventType: e.eventType,
	})
	if err != nil || n == 0 {
		return uuid.Nil, err
	}
	o, err := q.LockOrderByReservation(ctx, pgUUID(e.reservationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, err
	}
	switch o.Status {
	case orderStatusPaymentFailed:
		return uuid.Nil, closeRetryableOrder(ctx, q, o.ID, e.eventType)
	case orderStatusConfirmed:
		return o.ID.Bytes, nil
	}
	return uuid.Nil, nil
}

// recordedReservationEnd is the event type that ended the reservation, or "".
func recordedReservationEnd(ctx context.Context, q *checkoutdb.Queries, reservationID pgtype.UUID) (string, error) {
	end, err := q.GetReservationEnd(ctx, reservationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return end, err
}

// closeRetryableOrder moves a PAYMENT_FAILED order to the final state matching
// how its reservation ended, with one event.
func closeRetryableOrder(ctx context.Context, q *checkoutdb.Queries, orderID pgtype.UUID, end string) error {
	status, insert := orderStatusExpired, insertOrderExpiredOutbox
	if end == reservationReleased {
		status, insert = orderStatusCancelled, insertOrderCancelledOutbox
	}
	o, err := q.CloseRetryableOrder(ctx, checkoutdb.CloseRetryableOrderParams{ID: orderID, Status: status})
	if err != nil {
		return err
	}
	if err := q.ShowRefundOnClosedOrder(ctx, o.ID); err != nil {
		return err
	}
	return insert(ctx, q, o, o.EventVersion, time.Now().UTC())
}

func insertOrderCancelledOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, version int64, now time.Time) error {
	env, err := events.NewOrderCancelled(version, orderEventData(o), telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderCancelled)
}
