package main

import (
	"context"
	"errors"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"
)

// The capture is durable. A lost Inventory response or local commit can be
// recovered by issuing the same confirmation, even beyond the deadline.
func (w *outcomeWorker) confirmPayment(ctx context.Context, s checkoutdb.ClaimConfirmationsRow) {
	err := w.inventory.confirm(ctx, s.ReservationID.Bytes, s.OrderID.Bytes, s.PaymentAttemptID.Bytes)
	if err == nil {
		var ended reservationEnd
		var age float64
		err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
			order, err := q.ConfirmOrder(ctx, checkoutdb.ConfirmOrderParams{ID: s.OrderID, AttemptID: s.PaymentAttemptID})
			if err != nil {
				return err
			}
			if err := requireOne(q.AdvanceSagaStep(ctx, checkoutdb.AdvanceSagaStepParams{
				ID: s.ID, ExpectedStep: stepPaymentSucceeded, NextStep: stepInventoryConfirmed, LeaseOwner: s.LeaseOwner,
			})); err != nil {
				return err
			}
			if err := requireOne(q.CompleteConfirmation(ctx, checkoutdb.CompleteConfirmationParams{ID: s.ID, Owner: s.LeaseOwner})); err != nil {
				return err
			}
			if age, err = q.SagaAge(ctx, s.PaymentAttemptID); err != nil {
				return err
			}
			if ended, err = recordedReservationEnd(ctx, q, order.ReservationID); err != nil {
				return err
			}
			return insertOrderConfirmedOutbox(ctx, q, order)
		})
		if err == nil {
			telemetry.Logger(ctx).Info("order confirmed")
			w.metrics.ordersConfirmed.Add(ctx, 1)
			w.metrics.sagaEnded(ctx, age, sagaConfirmed)
		}
		if err == nil && ended.eventType != "" {
			flagContradiction(ctx, w.contradictions, s.OrderID.Bytes, ended.eventType)
		}
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	var conflict *service.Rejection
	if errors.As(err, &conflict) {
		w.refuseConfirmation(ctx, s, conflict.Code)
		return
	}
	// Inventory may already have committed, so only the same command can tell.
	reason := "confirmation uncertain"
	_, retryErr := checkoutdb.New(w.pool).RetryConfirmation(ctx, checkoutdb.RetryConfirmationParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text(reason),
		Delay: resilience.Backoff(w.retryBase, w.retryCap, s.RetryCount).Seconds(),
	})
	telemetry.Logger(ctx).Warn("confirmation deferred", "reason", reason, "retry_saved", retryErr == nil)
}

// refuseConfirmation ends confirmation on Inventory's word that this attempt
// can never be sold. The refund worker takes over from here.
func (w *outcomeWorker) refuseConfirmation(ctx context.Context, s checkoutdb.ClaimConfirmationsRow, code string) {
	n, err := checkoutdb.New(w.pool).BeginCompensation(ctx, checkoutdb.BeginCompensationParams{
		ID: s.ID, Owner: s.LeaseOwner, Reason: postgres.Text(code),
	})
	telemetry.Logger(ctx).Warn("captured payment cannot be fulfilled",
		"reason", code, "saved", err == nil && n == 1)
}
