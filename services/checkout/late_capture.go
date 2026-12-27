package main

import (
	"context"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

// findLateCaptures keeps asking the provider about payments that timed out
// here without an outcome. The provider may capture one later, and the callback
// for it can be lost. Queries grow rarer with age and stop once the provider
// still reports no capture after lateWindow.
func (w *recoveryWorker) findLateCaptures(ctx context.Context) error {
	q := checkoutdb.New(w.svc.pool)
	rows, err := q.ClaimTimedOutQueries(ctx, checkoutdb.ClaimTimedOutQueriesParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.svc.saga.leaseTTL.Seconds(), BatchSize: int32(w.batchSize),
	})
	if err != nil {
		return err
	}
	for _, s := range rows {
		ctx := jobContext(ctx, s.CorrelationID.String, "order_id", s.OrderID, "payment_attempt_id", s.PaymentAttemptID)
		if _, err := w.applyProviderOutcome(ctx, s.PaymentAttemptID.Bytes); err != nil {
			if ctx.Err() != nil {
				return err
			}
			telemetry.Logger(ctx).Warn("timed out payment could not be checked", "reason", err)
			if err := q.RetryTimedOutQuery(ctx, checkoutdb.RetryTimedOutQueryParams{
				ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text("late capture unknown"),
				Delay: resilience.Backoff(w.svc.saga.retryBase, w.svc.saga.retryCap, s.RetryCount).Seconds(),
			}); err != nil {
				return err
			}
			continue
		}
		// No-op if the outcome was a capture: its refund owns the saga now.
		if err := q.ScheduleTimedOutQuery(ctx, checkoutdb.ScheduleTimedOutQueryParams{
			ID: s.ID, Owner: s.LeaseOwner, Every: w.reconcileEvery.Seconds(), LateWindow: w.lateWindow.Seconds(),
			ClaimedAt: s.ClaimedAt,
		}); err != nil {
			return err
		}
	}
	return nil
}
