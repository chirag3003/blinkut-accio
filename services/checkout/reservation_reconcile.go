package main

import (
	"context"
	"errors"

	"blinkut/internal/postgres"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// closeLapsedOrders asks Inventory about retryable orders whose reservation
// should have ended one interval ago. Its event normally closes them; this
// covers events that the stream lost before Checkout read them. Every replica
// runs it: closing is guarded by the order's status.
func (w *outcomeWorker) closeLapsedOrders(ctx context.Context) error {
	after := postgres.UUID(uuid.Nil)
	for {
		orders, err := checkoutdb.New(w.pool).ListLapsedRetryableOrders(ctx, checkoutdb.ListLapsedRetryableOrdersParams{
			After: after, Grace: w.interval.Seconds(), BatchSize: w.batch,
		})
		if err != nil {
			return err
		}
		for _, o := range orders {
			after = o.ID
			if err := w.closeLapsedOrder(telemetry.WithCorrelationID(ctx, o.CorrelationID.String), o); err != nil {
				return err
			}
		}
		if len(orders) < int(w.batch) {
			return nil
		}
	}
}

func (w *outcomeWorker) closeLapsedOrder(ctx context.Context, o checkoutdb.ListLapsedRetryableOrdersRow) error {
	end, err := w.inventoryEnd(ctx, o.ReservationID, o.ID, o.CurrentAttemptID)
	var refused *service.Rejection
	if errors.As(err, &refused) {
		telemetry.Logger(ctx).Warn("lapsed order could not be reconciled", "order_id", uuid.UUID(o.ID.Bytes), "reason", refused.Code)
		return nil
	}
	if err != nil || end.eventType == "" {
		return err
	}
	err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error { return closeRetryableOrder(ctx, q, o.ID, end) })
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // Closed or retried meanwhile.
	}
	if err == nil {
		telemetry.Logger(ctx).Warn("order closed without its reservation event", "order_id", uuid.UUID(o.ID.Bytes))
	}
	return err
}

// inventoryEnd repeats the failure command, which reports how the reservation
// ended or expires it now. The end is empty if the reservation is still live.
func (w *outcomeWorker) inventoryEnd(ctx context.Context, reservation, order, attempt pgtype.UUID) (end reservationEnd, err error) {
	res, err := w.inventory.failPayment(ctx, reservation.Bytes, order.Bytes, attempt.Bytes)
	switch {
	case errors.Is(err, errReservationReleased):
		return reservationEnd{eventType: reservationReleased}, nil
	case err == nil && res.Outcome == "EXPIRED":
		end.eventType = reservationExpired
	}
	return end, err
}
