package main

import (
	"context"
	"errors"

	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"
)

// The capture is durable. A lost Inventory response or local commit can be
// recovered by issuing the same confirmation, even beyond the deadline.
func (w *outcomeWorker) confirmPayment(ctx context.Context, s checkoutdb.ClaimConfirmationsRow) {
	err := w.inventory.confirm(ctx, s.ReservationID.Bytes, s.OrderID.Bytes, s.PaymentAttemptID.Bytes)
	if err == nil {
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
			return insertOrderConfirmedOutbox(ctx, q, order)
		})
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	reason := "confirmation uncertain"
	var conflict *rejection
	if errors.As(err, &conflict) {
		reason = conflict.code
	}
	_, retryErr := checkoutdb.New(w.pool).RetryConfirmation(ctx, checkoutdb.RetryConfirmationParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: pgText(reason),
		Delay: backoff(w.retryBase, w.retryCap, s.RetryCount).Seconds(),
	})
	telemetry.Logger(ctx).Warn("confirmation deferred", "reason", reason, "retry_saved", retryErr == nil)
}
