package main

import (
	"context"
	"errors"

	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

// reconcilePayment asks the provider for an outcome that no callback has
// brought, and applies it exactly as a callback would be.
func (w *recoveryWorker) reconcilePayment(ctx context.Context, s checkoutdb.ClaimDueSagasRow) error {
	err := w.applyProviderOutcome(ctx, s.PaymentAttemptID.Bytes)
	next := checkoutdb.ScheduleNextQueryParams{
		ID: s.ID, Owner: s.LeaseOwner, Every: w.reconcileEvery.Seconds(), Failed: err != nil,
	}
	if err != nil {
		next.LastError = pgText(err.Error())
	}
	_, saveErr := checkoutdb.New(w.svc.pool).ScheduleNextQuery(ctx, next)
	return errors.Join(err, saveErr)
}

// applyProviderOutcome changes nothing while the payment is unresolved.
func (w *recoveryWorker) applyProviderOutcome(ctx context.Context, attemptID uuid.UUID) error {
	outcome, settled, err := w.svc.provider.paymentOutcome(ctx, attemptID)
	if err != nil || !settled {
		return err
	}
	// The outcome is a fact, not this worker's progress, so it needs no
	// lease: applyOutcome is guarded by the attempt's own status.
	return withTx(ctx, w.svc.pool, func(q *checkoutdb.Queries) error {
		return applyOutcome(ctx, q, outcome, retryPolicy{w.svc.saga.retryBase, w.svc.saga.retryCap})
	})
}

// paymentOutcome is the provider's status query. settled is false while the
// payment is unresolved. The outcome has no event ID: it is not a callback.
func (p *mockProvider) paymentOutcome(ctx context.Context, attemptID uuid.UUID) (outcome paymentEvent, settled bool, err error) {
	payment, err := checkoutdb.New(p.pool).GetMockPaymentByAttempt(ctx, pgUUID(attemptID))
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
