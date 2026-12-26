package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	errRefundUnknown = errors.New("provider has no such refund")
	errRefundRefused = errors.New("provider has no such captured payment")
)

// requestRefund refunds a captured payment in full. A repeated key returns the
// refund it created, and starts it again only if it had failed.
func (p *mockProvider) requestRefund(ctx context.Context, key, paymentID string, amount int64) (checkoutdb.CheckoutMockRefund, error) {
	refund, err := checkoutdb.New(p.pool).RequestMockRefund(ctx, checkoutdb.RequestMockRefundParams{
		RefundID: "ref_" + uuid.NewString(), RefundKey: key, PaymentID: paymentID, Amount: amount,
		ResolvesAt: postgres.Timestamptz(time.Now().Add(p.delay())), CorrelationID: telemetry.CorrelationID(ctx),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		err = errRefundRefused
	}
	return refund, err
}

// refundByKey is the provider's refund status query.
func (p *mockProvider) refundByKey(ctx context.Context, key string) (checkoutdb.CheckoutMockRefund, error) {
	refund, err := checkoutdb.New(p.pool).GetMockRefundByKey(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		err = errRefundUnknown
	}
	return refund, err
}

// refundOutcome turns a provider answer into the outcome a callback would
// bring. It has no event ID, but does name the refund.
func refundOutcome(refund checkoutdb.CheckoutMockRefund, a checkoutdb.CheckoutPaymentAttempt) (outcome paymentEvent, settled bool) {
	outcome = paymentEvent{
		OrderID: uuid.UUID(a.OrderID.Bytes).String(), PaymentAttemptID: uuid.UUID(a.ID.Bytes).String(),
		PaymentID: refund.PaymentID, RefundID: refund.RefundID,
		Amount: refund.Amount, Currency: a.Currency, OccurredAt: refund.UpdatedAt.Time.UTC(),
	}
	switch refund.Status {
	case "SUCCEEDED":
		outcome.EventType = "refund.succeeded"
	case "FAILED":
		outcome.EventType = "refund.failed"
	default:
		return outcome, false
	}
	return outcome, true
}

// settleRefunds resolves due refunds and schedules their callbacks with them.
func (p *mockProvider) settleRefunds(ctx context.Context) error {
	return withTx(ctx, p.pool, func(q *checkoutdb.Queries) error {
		settled, err := q.SettleMockRefunds(ctx, p.refundFailures)
		if err != nil {
			return err
		}
		for _, r := range settled {
			if r.Scenario == "missing" {
				continue
			}
			event := paymentEvent{
				EventID: "evt_" + uuid.NewString(), EventType: "refund.succeeded",
				PaymentID: r.PaymentID, OrderID: uuid.UUID(r.OrderID.Bytes).String(),
				PaymentAttemptID: uuid.UUID(r.PaymentAttemptID.Bytes).String(),
				Amount:           r.Amount, Currency: r.Currency, OccurredAt: r.ResolvesAt.Time.UTC(),
			}
			if r.Status == "FAILED" {
				event.EventType = "refund.failed"
			}
			ctx := telemetry.WithCorrelationID(ctx, r.CorrelationID)
			if err := scheduleDelivery(ctx, q, event); err != nil {
				return err
			}
			if r.Scenario == "duplicate" {
				if err := scheduleDelivery(ctx, q, event); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
