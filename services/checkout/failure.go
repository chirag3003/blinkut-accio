package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func applyPaymentFailed(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt) (failed bool, err error) {
	// Duplicate or stale failures change nothing, and a failure never undoes a capture.
	if a.PaymentStatus == paymentStatusSucceeded ||
		a.PaymentStatus == paymentStatusFailed ||
		a.PaymentStatus == paymentStatusTimedOut {
		return false, nil
	}
	if o.CurrentAttemptID != a.ID || o.Status != orderStatusPending || a.PaymentStatus != paymentStatusPending {
		return false, nil
	}
	if err := requireOne(q.RecordPaymentFailure(ctx, a.ID)); err != nil {
		return false, err
	}
	err = requireOne(q.RecordFailedSaga(ctx, checkoutdb.RecordFailedSagaParams{
		AttemptID:     a.ID,
		CorrelationID: postgres.Text(telemetry.CorrelationID(ctx)),
	}))
	return err == nil, err
}

func (w *outcomeWorker) compensateFailures(ctx context.Context) error {
	rows, err := checkoutdb.New(w.pool).ClaimFailureCompensations(ctx, checkoutdb.ClaimFailureCompensationsParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	for _, row := range rows {
		job := jobContext(ctx, row.CorrelationID.String, "reservation_id", row.ReservationID, "order_id", row.OrderID, "payment_attempt_id", row.PaymentAttemptID)
		jobs.Go(func() { w.compensateFailure(job, row) })
	}
	jobs.Wait()
	return nil
}

func (w *outcomeWorker) compensateFailure(ctx context.Context, s checkoutdb.ClaimFailureCompensationsRow) {
	res, err := w.inventory.failPayment(ctx, s.ReservationID.Bytes, s.OrderID.Bytes, s.PaymentAttemptID.Bytes)
	if errors.Is(err, errReservationReleased) {
		// Cancelled after an earlier /fail reopened it, before we saved that.
		res, err = failInventoryResult{Outcome: "RELEASED"}, nil
	}
	var age float64
	if err == nil {
		now := time.Now().UTC()
		err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
			var order checkoutdb.CheckoutOrder
			var err error
			if res.Outcome != "EXPIRED" {
				order, err = q.FailOrderRetryable(ctx, checkoutdb.FailOrderRetryableParams{
					ID: s.OrderID, AttemptID: s.PaymentAttemptID,
				})
			} else {
				order, err = q.ExpireOrderOnFailure(ctx, checkoutdb.ExpireOrderOnFailureParams{
					ID: s.OrderID, AttemptID: s.PaymentAttemptID,
				})
			}
			if errors.Is(err, pgx.ErrNoRows) {
				return errLeaseLost
			}
			if err != nil {
				return err
			}
			attempt, err := q.GetPaymentAttempt(ctx, s.PaymentAttemptID)
			if err != nil {
				return err
			}
			if err := requireOne(q.CompleteFailureCompensation(ctx, checkoutdb.CompleteFailureCompensationParams{
				ID: s.ID, Owner: s.LeaseOwner,
			})); err != nil {
				return err
			}
			if age, err = q.SagaAge(ctx, s.PaymentAttemptID); err != nil {
				return err
			}
			expiresAt := res.ExpiresAt.UTC()
			if order.ReservationExpiresAt.Valid {
				expiresAt = order.ReservationExpiresAt.Time.UTC()
			}
			if res.Outcome != "EXPIRED" {
				end, err := recordedReservationEnd(ctx, q, order.ReservationID)
				if err != nil {
					return err
				}
				if res.Outcome == "RELEASED" {
					end.eventType = reservationReleased
				}
				retryable := end.eventType == ""
				if err := insertPaymentFailedOutbox(ctx, q, order, attempt, retryable, order.EventVersion, expiresAt, now); err != nil || retryable {
					return err
				}
				return closeRetryableOrder(ctx, q, order.ID, end)
			}
			if err := insertPaymentFailedOutbox(ctx, q, order, attempt, false, order.EventVersion-1, expiresAt, now); err != nil {
				return err
			}
			if err := q.ShowRefundOnClosedOrder(ctx, order.ID); err != nil {
				return err
			}
			return insertOrderExpiredOutbox(ctx, q, order, order.EventVersion, uuid.Nil, now)
		})
	}
	if err == nil {
		w.metrics.sagaEnded(ctx, age, sagaPaymentFailed)
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	reason := "failure compensation deferred"
	var conflict *service.Rejection
	if errors.As(err, &conflict) {
		reason = conflict.Code
	}
	_, retryErr := checkoutdb.New(w.pool).RetryFailureCompensation(ctx, checkoutdb.RetryFailureCompensationParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text(reason),
		Delay: resilience.Backoff(w.retryBase, w.retryCap, s.RetryCount).Seconds(),
	})
	telemetry.Logger(ctx).Warn("failure compensation deferred", "reason", reason, "retry_saved", retryErr == nil)
}

func insertPaymentFailedOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt, retryEligible bool, version int64, expiresAt, now time.Time) error {
	exp := expiresAt.UTC().Format(time.RFC3339Nano)
	data := attemptEventData(o, a)
	data.RetryEligible, data.ExpiresAt = &retryEligible, &exp
	env, err := events.NewPaymentFailed(version, data, telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingPaymentFailed)
}

func insertOrderExpiredOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, version int64, cause uuid.UUID, now time.Time) error {
	env, err := events.NewOrderExpired(version, orderEventData(o), telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	if cause != uuid.Nil {
		env.CausationID = &cause
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderExpired)
}
