package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

const stepCompensatingRefund = "COMPENSATING_REFUND"

// refundWorker returns captured payments that cannot fulfil their order. Such
// a payment's saga stays at COMPENSATING_REFUND until the provider confirms.
type refundWorker struct {
	*outcomeWorker
	provider                       *mockProvider
	reconcileAfter, reconcileEvery time.Duration
}

func (w *refundWorker) refundPayments(ctx context.Context) error {
	owner := postgres.UUID(uuid.New())
	rows, err := checkoutdb.New(w.pool).ClaimRefunds(ctx, checkoutdb.ClaimRefundsParams{
		Owner: owner, Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil || len(rows) == 0 {
		return err
	}
	defer keepLeases(ctx, w.pool, owner, w.lease)()
	var jobs sync.WaitGroup
	for _, row := range rows {
		job := jobContext(ctx, row.CorrelationID.String, "order_id", row.OrderID, "payment_attempt_id", row.PaymentAttemptID)
		jobs.Go(func() { w.refundPayment(job, row) })
	}
	jobs.Wait()
	return nil
}

func (w *refundWorker) refundPayment(ctx context.Context, s checkoutdb.ClaimRefundsRow) {
	log := telemetry.Logger(ctx)
	attempt, err := checkoutdb.New(w.pool).GetPaymentAttempt(ctx, s.PaymentAttemptID)
	// PENDING means a request may have reached the provider already.
	ask := err == nil && attempt.RefundStatus != refundStatusPending
	if ask {
		err = w.saveIntent(ctx, s)
	}
	if err != nil {
		// Nothing was sent. The saga is claimed again once its lease expires.
		if ctx.Err() == nil && !errors.Is(err, errLeaseLost) {
			log.Error("refund could not be started", "error", err)
		}
		return
	}
	if err = w.advanceRefund(ctx, s, attempt, ask); err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	_, retryErr := checkoutdb.New(w.pool).RetryRefund(ctx, checkoutdb.RetryRefundParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text("refund uncertain"),
		Delay: resilience.Backoff(w.retryBase, w.retryCap, s.RetryCount).Seconds(),
	})
	log.Warn("refund deferred", "reason", err, "retry_saved", retryErr == nil)
}

// saveIntent commits refund_status PENDING, which must come before any request.
func (w *refundWorker) saveIntent(ctx context.Context, s checkoutdb.ClaimRefundsRow) error {
	return withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
		if _, err := q.LockOrderByID(ctx, s.OrderID); err != nil {
			return err
		}
		attempt, err := q.LockPaymentAttempt(ctx, s.PaymentAttemptID)
		if err != nil {
			return err
		}
		saga, err := q.LockSagaByAttempt(ctx, s.PaymentAttemptID)
		if err != nil {
			return err
		}
		if saga.CurrentStep != stepCompensatingRefund || saga.LeaseOwner != s.LeaseOwner {
			return errLeaseLost
		}
		if attempt.RefundStatus == refundStatusFailed {
			return requireOne(q.RepeatFailedRefund(ctx, attempt.ID))
		}
		attempt, err = q.BeginRefund(ctx, checkoutdb.BeginRefundParams{ID: attempt.ID, Reason: s.LastError})
		if err != nil {
			return err
		}
		order, err := q.OpenOrderRefund(ctx, checkoutdb.OpenOrderRefundParams{ID: s.OrderID, AttemptID: attempt.ID})
		if err != nil {
			return err
		}
		return insertRefundInitiatedOutbox(ctx, q, order, attempt)
	})
}

// advanceRefund learns where the refund stands, and requests it if ask is set
// or if the provider has never heard of it.
func (w *refundWorker) advanceRefund(ctx context.Context, s checkoutdb.ClaimRefundsRow, a checkoutdb.CheckoutPaymentAttempt, ask bool) error {
	key := "refund:" + a.ProviderPaymentID.String
	var refund checkoutdb.CheckoutMockRefund
	var err error
	if !ask {
		refund, err = w.provider.refundByKey(ctx, key)
		ask = errors.Is(err, errRefundUnknown)
	}
	delay := w.reconcileEvery
	if ask {
		delay = w.reconcileAfter
		refund, err = w.provider.requestRefund(ctx, key, a.ProviderPaymentID.String, a.Amount.Int64)
	}
	if err != nil {
		return err
	}
	var done applied
	err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
		if outcome, settled := refundOutcome(refund, a); settled {
			var err error
			done, err = applyOutcome(ctx, q, outcome, w.retryPolicy())
			return err
		}
		// Attempt before saga, as in every other transaction.
		if err := requireOne(q.SaveRefundID(ctx, checkoutdb.SaveRefundIDParams{ID: a.ID, RefundID: postgres.Text(refund.RefundID)})); err != nil {
			return err
		}
		return requireOne(q.ScheduleRefundQuery(ctx, checkoutdb.ScheduleRefundQueryParams{
			ID: s.ID, Owner: s.LeaseOwner, Delay: delay.Seconds(),
		}))
	})
	if err == nil {
		w.metrics.outcome(ctx, done)
	}
	return err
}

// applyRefund records a refund outcome from a callback or a query. The caller
// has matched it to the attempt and holds the order and attempt locks.
func applyRefund(ctx context.Context, q *checkoutdb.Queries, a checkoutdb.CheckoutPaymentAttempt, e paymentEvent, retry retryPolicy) (applied, error) {
	none := applied{}
	if a.RefundStatus == refundStatusNone {
		return none, errMismatch // Never requested.
	}
	if a.RefundStatus == refundStatusRefunded {
		return none, nil
	}
	refundID := a.RefundID
	if e.RefundID != "" {
		refundID = postgres.Text(e.RefundID)
	}
	if !refundID.Valid {
		return none, errUnassociated
	}
	if e.EventType == "refund.failed" {
		if a.RefundStatus == refundStatusFailed {
			return none, nil
		}
		if err := requireOne(q.RecordRefundFailure(ctx, checkoutdb.RecordRefundFailureParams{ID: a.ID, RefundID: refundID})); err != nil {
			return none, err
		}
		saga, err := q.LockSagaByAttempt(ctx, a.ID)
		if err != nil {
			return none, err
		}
		telemetry.Logger(ctx).Warn("provider could not refund", "order_id", uuid.UUID(a.OrderID.Bytes), "payment_attempt_id", uuid.UUID(a.ID.Bytes))
		return none, requireOne(q.RecordFailedRefundSaga(ctx, checkoutdb.RecordFailedRefundSagaParams{
			AttemptID: a.ID, Delay: resilience.Backoff(retry.base, retry.cap, saga.RetryCount).Seconds(),
		}))
	}
	// A success is final, also after a failure: the same refund was tried again.
	a, err := q.RecordRefundSuccess(ctx, checkoutdb.RecordRefundSuccessParams{ID: a.ID, RefundID: refundID})
	if err != nil {
		return none, err
	}
	order, err := q.CompleteOrderRefund(ctx, a.OrderID)
	if err != nil {
		return none, err
	}
	if err := requireOne(q.CompleteRefundSaga(ctx, a.ID)); err != nil {
		return none, err
	}
	age, err := q.SagaAge(ctx, a.ID)
	if err != nil {
		return none, err
	}
	return applied{refunded: true, refundedAfter: age}, insertRefundCompletedOutbox(ctx, q, order, a)
}

// applyLateCapture handles money that arrived after its attempt had ended.
// Inventory has already let go of the attempt, so it can only be refunded.
func applyLateCapture(ctx context.Context, q *checkoutdb.Queries, a checkoutdb.CheckoutPaymentAttempt) error {
	if err := requireOne(q.RecordLateCapture(ctx, a.ID)); err != nil {
		return err
	}
	n, err := q.RecordLateCaptureSaga(ctx, checkoutdb.RecordLateCaptureSagaParams{
		AttemptID: a.ID, CorrelationID: postgres.Text(telemetry.CorrelationID(ctx)),
	})
	if err == nil && n == 0 {
		return errFailureUnsettled
	}
	return err
}

// checkRetryAllowed keeps an order closed to new attempts while it owes money.
func checkRetryAllowed(ctx context.Context, q *checkoutdb.Queries, order checkoutdb.CheckoutOrder) error {
	owed, err := q.HasUnresolvedRefund(ctx, order.ID)
	if err == nil && owed {
		return errCheckoutInProgress
	}
	return err
}
