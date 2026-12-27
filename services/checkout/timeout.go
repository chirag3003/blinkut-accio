package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func (w *outcomeWorker) expireTimedOutPayments(ctx context.Context) error {
	rows, err := checkoutdb.New(w.pool).ClaimTimedOutPayments(ctx, checkoutdb.ClaimTimedOutPaymentsParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	for _, row := range rows {
		job := jobContext(ctx, row.CorrelationID.String, "reservation_id", row.ReservationID, "order_id", row.OrderID, "payment_attempt_id", row.PaymentAttemptID)
		jobs.Go(func() { w.expireTimedOutPayment(job, row) })
	}
	jobs.Wait()
	return nil
}

func (w *outcomeWorker) expireTimedOutPayment(ctx context.Context, s checkoutdb.ClaimTimedOutPaymentsRow) {
	err := expireUnpaidOrder(ctx, w.pool, w.inventory, w.metrics, unpaidSaga{
		id: s.ID, order: s.OrderID, attempt: s.PaymentAttemptID, reservation: s.ReservationID, owner: s.LeaseOwner,
	})
	if err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	delay := resilience.Backoff(w.retryBase, w.retryCap, s.RetryCount)
	reason := "timeout expiry deferred"
	var conflict *service.Rejection
	switch {
	case errors.Is(err, errReservationNotDue):
		delay = min(w.interval, 500*time.Millisecond)
		reason = "RESERVATION_NOT_DUE"
	case errors.As(err, &conflict):
		reason = conflict.Code
	}
	_, retryErr := checkoutdb.New(w.pool).RetryTimeout(ctx, checkoutdb.RetryTimeoutParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text(reason),
		Delay: delay.Seconds(),
	})
	telemetry.Logger(ctx).Warn("payment timeout deferred", "reason", reason, "retry_saved", retryErr == nil)
}

// unpaidSaga is a leased saga at PAYMENT_INITIATED.
type unpaidSaga struct{ id, order, attempt, reservation, owner pgtype.UUID }

// expireUnpaidOrder closes an order whose payment has no outcome, once
// Inventory says that its reservation is over. A later capture is refunded.
func expireUnpaidOrder(ctx context.Context, pool *pgxpool.Pool, inventory *inventoryClient, m *checkoutMetrics, s unpaidSaga) error {
	if err := inventory.expirePayment(ctx, s.reservation.Bytes, s.order.Bytes, s.attempt.Bytes); err != nil {
		return err
	}
	var age float64
	err := withTx(ctx, pool, func(q *checkoutdb.Queries) error {
		order, err := q.ExpireOrderOnTimeout(ctx, checkoutdb.ExpireOrderOnTimeoutParams{ID: s.order, AttemptID: s.attempt})
		if errors.Is(err, pgx.ErrNoRows) {
			return errLeaseLost
		}
		if err != nil {
			return err
		}
		if err := requireOne(q.RecordPaymentTimeout(ctx, s.attempt)); err != nil {
			return err
		}
		if err := requireOne(q.CompleteTimeoutSaga(ctx, checkoutdb.CompleteTimeoutSagaParams{ID: s.id, Owner: s.owner})); err != nil {
			return err
		}
		if age, err = q.SagaAge(ctx, s.attempt); err != nil {
			return err
		}
		if err := q.ShowRefundOnClosedOrder(ctx, order.ID); err != nil {
			return err
		}
		end, err := recordedReservationEnd(ctx, q, order.ReservationID)
		if err != nil {
			return err
		}
		return insertOrderExpiredOutbox(ctx, q, order, order.EventVersion, end.eventID, time.Now().UTC())
	})
	if err == nil {
		m.paymentsTimedOut.Add(ctx, 1)
		m.sagaEnded(ctx, age, sagaTimedOut)
	}
	return err
}
