package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

const (
	reservationExpired  = "ReservationExpired"
	reservationReleased = "ReservationReleased"
)

func newContradictionCounter() (metric.Int64Counter, error) {
	return otel.Meter("blinkut").Int64Counter("checkout.reservation.contradictions")
}

// flagContradiction reports a sale whose reservation Inventory also says ended.
// The confirmation stands.
func flagContradiction(ctx context.Context, contradictions metric.Int64Counter, orderID uuid.UUID, eventType string) {
	contradictions.Add(ctx, 1)
	telemetry.Logger(ctx).Error("reservation ended for a confirmed order", "order_id", orderID, "event_type", eventType)
}

// reservationEnd is the event that ended the Reservation of an order.
type reservationEnd struct {
	eventID, reservationID uuid.UUID
	eventType              string
	correlationID          string
}

// applyReservationEnd records the outcome and closes a retryable order. It does
// nothing for a redelivery. An initiating or pending order is left to its saga,
// which gets Inventory's answer or finds the recorded outcome. It reports a
// confirmed order, which the event contradicts.
func applyReservationEnd(ctx context.Context, q *checkoutdb.Queries, e reservationEnd) (contradicted uuid.UUID, err error) {
	// Recorded before the order is locked: a saga making the order retryable
	// either sees the row or holds a lock that we wait for.
	n, err := q.RecordReservationEnd(ctx, checkoutdb.RecordReservationEndParams{
		EventID: postgres.UUID(e.eventID), ReservationID: postgres.UUID(e.reservationID), EventType: e.eventType,
	})
	if err != nil || n == 0 {
		return uuid.Nil, err
	}
	o, err := q.LockOrderByReservation(ctx, postgres.UUID(e.reservationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, err
	}
	switch o.Status {
	case orderStatusPaymentFailed:
		return uuid.Nil, closeRetryableOrder(ctx, q, o.ID, e)
	case orderStatusPending:
		return uuid.Nil, q.ReconcilePaymentNow(ctx, o.CurrentAttemptID)
	case orderStatusConfirmed:
		return o.ID.Bytes, nil
	}
	return uuid.Nil, nil
}

// recordedReservationEnd is the event that ended the reservation. Its type is
// empty if none has.
func recordedReservationEnd(ctx context.Context, q *checkoutdb.Queries, reservationID pgtype.UUID) (reservationEnd, error) {
	end, err := q.GetReservationEnd(ctx, reservationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return reservationEnd{}, nil
	}
	return reservationEnd{eventID: end.EventID.Bytes, reservationID: end.ReservationID.Bytes, eventType: end.EventType}, err
}

// closeRetryableOrder moves a PAYMENT_FAILED order to the final state matching
// how its reservation ended, with one event. end has no event ID if Inventory
// was asked instead.
func closeRetryableOrder(ctx context.Context, q *checkoutdb.Queries, orderID pgtype.UUID, end reservationEnd) error {
	status, insert := orderStatusExpired, insertOrderExpiredOutbox
	if end.eventType == reservationReleased {
		status, insert = orderStatusCancelled, insertOrderCancelledOutbox
	}
	o, err := q.CloseRetryableOrder(ctx, checkoutdb.CloseRetryableOrderParams{ID: orderID, Status: status})
	if err != nil {
		return err
	}
	if err := q.ShowRefundOnClosedOrder(ctx, o.ID); err != nil {
		return err
	}
	return insert(ctx, q, o, o.EventVersion, end.eventID, time.Now().UTC())
}

func insertOrderCancelledOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, version int64, cause uuid.UUID, now time.Time) error {
	env, err := events.NewOrderCancelled(version, orderEventData(o), telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	if cause != uuid.Nil {
		env.CausationID = &cause
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderCancelled)
}
