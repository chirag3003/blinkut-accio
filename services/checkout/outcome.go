package main

import (
	"context"
	"encoding/json"
	"errors"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	errMismatch         = errors.New("payment does not match attempt")
	errUnassociated     = errors.New("provider association pending")
	errFailureUnsettled = errors.New("earlier failure is not settled")
)

func (w *outcomeWorker) processReceipt(ctx context.Context, r checkoutdb.CheckoutWebhookInbox) {
	var event paymentEvent
	err := json.Unmarshal(r.Payload, &event)
	if err == nil {
		err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
			if err := applyOutcome(ctx, q, event, w.retryPolicy()); err != nil {
				return err
			}
			return requireOne(q.MarkReceiptProcessed(ctx, checkoutdb.MarkReceiptProcessedParams{
				EventID: r.EventID, Owner: r.LeaseOwner,
			}))
		})
	}
	if err == nil {
		telemetry.Logger(ctx).Info("payment receipt applied", "event_type", event.EventType)
	}
	if err == nil || errors.Is(err, errLeaseLost) || ctx.Err() != nil {
		return
	}
	status, reason, count := "RECEIVED", "processing failed", r.AttemptCount+1
	switch {
	case errors.Is(err, errUnassociated), errors.Is(err, errFailureUnsettled):
		// Initiation, a refund request or a failure command can be recovering
		// after a crash. Waiting must not exhaust the receipt's budget.
		count, reason = r.AttemptCount, err.Error()
	case errors.Is(err, errMismatch):
		status, reason = "DEAD_LETTER", err.Error()
	case count >= w.attempts:
		status = "DEAD_LETTER"
	}
	n, retryErr := checkoutdb.New(w.pool).RescheduleReceipt(ctx, checkoutdb.RescheduleReceiptParams{
		EventID: r.EventID, Owner: r.LeaseOwner, Status: status, LastError: postgres.Text(reason),
		AttemptCount: count, Delay: resilience.Backoff(w.retryBase, w.retryCap, r.AttemptCount).Seconds(),
	})
	if retryErr != nil {
		telemetry.Logger(ctx).Error("receipt retry could not be saved")
	} else if n == 1 {
		telemetry.Logger(ctx).Warn("payment receipt retained", "status", status, "reason", reason)
	}
}

// applyOutcome is also the entry point for provider status queries. The caller
// owns the transaction, including the source-specific acknowledgement.
func applyOutcome(ctx context.Context, q *checkoutdb.Queries, e paymentEvent, retry retryPolicy) error {
	orderID, err := uuid.Parse(e.OrderID)
	if err != nil {
		return errMismatch
	}
	attemptID, err := uuid.Parse(e.PaymentAttemptID)
	if err != nil {
		return errMismatch
	}
	o, err := q.LockOrderByID(ctx, postgres.UUID(orderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return errMismatch
	}
	if err != nil {
		return err
	}
	a, err := q.LockPaymentAttempt(ctx, postgres.UUID(attemptID))
	if errors.Is(err, pgx.ErrNoRows) {
		return errMismatch
	}
	if err != nil {
		return err
	}
	if a.OrderID != o.ID || a.ReservationID != o.ReservationID || !a.Amount.Valid ||
		a.Amount.Int64 != e.Amount || a.Currency != e.Currency {
		return errMismatch
	}
	if !a.ProviderPaymentID.Valid {
		return errUnassociated
	}
	if a.ProviderPaymentID.String != e.PaymentID {
		return errMismatch
	}
	switch e.EventType {
	case "payment.succeeded":
		if a.PaymentStatus == paymentStatusSucceeded {
			return nil
		}
		if a.PaymentStatus == paymentStatusFailed || a.PaymentStatus == paymentStatusTimedOut {
			return applyLateCapture(ctx, q, a)
		}
		if o.CurrentAttemptID != a.ID || o.Status != orderStatusPending || a.PaymentStatus != paymentStatusPending {
			return errMismatch
		}
		if err := requireOne(q.RecordPaymentSuccess(ctx, a.ID)); err != nil {
			return err
		}
		return requireOne(q.RecordCapturedSaga(ctx, checkoutdb.RecordCapturedSagaParams{
			AttemptID: a.ID, CorrelationID: postgres.Text(telemetry.CorrelationID(ctx)),
		}))
	case "payment.failed":
		return applyPaymentFailed(ctx, q, o, a)
	case "refund.succeeded", "refund.failed":
		return applyRefund(ctx, q, a, e, retry)
	}
	return errMismatch
}

func requireOne(n int64, err error) error {
	if err != nil {
		return err
	}
	if n != 1 {
		return errLeaseLost
	}
	return nil
}
