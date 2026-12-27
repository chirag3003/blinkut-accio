package main

import (
	"context"
	"errors"

	"blinkut/internal/postgres"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

// reconcilePayment asks the provider for an outcome that no callback has
// brought, and applies it exactly as a callback would be. A payment without an
// outcome does not wait for its deadline if the reservation is already over.
func (w *recoveryWorker) reconcilePayment(ctx context.Context, s checkoutdb.ClaimDueSagasRow) error {
	settled, err := w.applyProviderOutcome(ctx, s.PaymentAttemptID.Bytes)
	if err == nil && !settled {
		var closed bool
		if closed, err = w.expireEndedReservation(ctx, s); closed || errors.Is(err, errLeaseLost) {
			return err
		}
	}
	next := checkoutdb.ScheduleNextQueryParams{
		ID: s.ID, Owner: s.LeaseOwner, Every: w.reconcileEvery.Seconds(), Failed: err != nil,
	}
	if err != nil {
		next.LastError = postgres.Text(err.Error())
	}
	_, saveErr := checkoutdb.New(w.svc.pool).ScheduleNextQuery(ctx, next)
	return errors.Join(err, saveErr)
}

// expireEndedReservation closes the order if the reservation behind its pending
// payment is recorded as ended.
func (w *recoveryWorker) expireEndedReservation(ctx context.Context, s checkoutdb.ClaimDueSagasRow) (closed bool, err error) {
	q := checkoutdb.New(w.svc.pool)
	attempt, err := q.GetPaymentAttempt(ctx, s.PaymentAttemptID)
	if err != nil {
		return false, err
	}
	end, err := recordedReservationEnd(ctx, q, attempt.ReservationID)
	if err != nil || end.eventType == "" {
		return false, err
	}
	err = expireUnpaidOrder(ctx, w.svc.pool, w.svc.inventory, w.svc.saga.metrics, unpaidSaga{
		id: s.ID, order: s.OrderID, attempt: s.PaymentAttemptID, reservation: attempt.ReservationID, owner: s.LeaseOwner,
	})
	return err == nil, err
}

// applyProviderOutcome changes nothing while the payment is unresolved.
func (w *recoveryWorker) applyProviderOutcome(ctx context.Context, attemptID uuid.UUID) (settled bool, err error) {
	outcome, settled, err := w.svc.provider.paymentOutcome(ctx, attemptID)
	if err != nil || !settled {
		return false, err
	}
	// The outcome is a fact, not this worker's progress, so it needs no
	// lease: applyOutcome is guarded by the attempt's own status.
	var done applied
	err = withTx(ctx, w.svc.pool, func(q *checkoutdb.Queries) error {
		var err error
		done, err = applyOutcome(ctx, q, outcome, retryPolicy{w.svc.saga.retryBase, w.svc.saga.retryCap})
		return err
	})
	if err == nil {
		w.svc.saga.metrics.outcome(ctx, done)
	}
	return true, err
}

// paymentOutcome is the provider's status query. settled is false while the
// payment is unresolved. The outcome has no event ID: it is not a callback.
func (p *mockProvider) paymentOutcome(ctx context.Context, attemptID uuid.UUID) (outcome paymentEvent, settled bool, err error) {
	payment, err := checkoutdb.New(p.pool).GetMockPaymentByAttempt(ctx, postgres.UUID(attemptID))
	if err != nil {
		return paymentEvent{}, false, err
	}
	outcome = paymentEvent{
		OrderID: uuid.UUID(payment.OrderID.Bytes).String(), PaymentID: payment.PaymentID,
		PaymentAttemptID: attemptID.String(), Amount: payment.Amount, Currency: payment.Currency,
		OccurredAt: payment.UpdatedAt.Time.UTC(),
	}
	if payment.ResolvesAt.Valid {
		outcome.OccurredAt = payment.ResolvesAt.Time.UTC()
	}
	switch payment.Status {
	case "SUCCEEDED":
		outcome.EventType = "payment.succeeded"
	case "FAILED":
		outcome.EventType = "payment.failed"
	default:
		return outcome, false, nil
	}
	return outcome, true, nil
}
