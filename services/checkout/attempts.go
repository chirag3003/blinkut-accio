package main

import (
	"context"
	"fmt"

	"blinkut/internal/postgres"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

const (
	paymentStatusPending   = "PENDING"
	paymentStatusSucceeded = "SUCCEEDED"
	paymentStatusFailed    = "FAILED"
	paymentStatusTimedOut  = "TIMED_OUT"

	refundStatusNone     = "NONE"
	refundStatusPending  = "PENDING"
	refundStatusRefunded = "REFUNDED"
	refundStatusFailed   = "FAILED"
)

func createPaymentAttempt(ctx context.Context, q *checkoutdb.Queries, attemptID, orderID uuid.UUID, attemptNumber int32, reservationID uuid.UUID) error {
	return q.InsertPaymentAttempt(ctx, checkoutdb.InsertPaymentAttemptParams{
		ID:            postgres.UUID(attemptID),
		OrderID:       postgres.UUID(orderID),
		AttemptNumber: attemptNumber,
		ReservationID: postgres.UUID(reservationID),
	})
}

func saveAttemptSnapshot(ctx context.Context, q *checkoutdb.Queries, attemptID uuid.UUID, snap orderSnapshot) error {
	n, err := q.SaveAttemptSnapshot(ctx, checkoutdb.SaveAttemptSnapshotParams{
		ID:              postgres.UUID(attemptID),
		StoreID:         postgres.Text(snap.StoreID),
		ProductID:       postgres.Text(snap.ProductID),
		ProductName:     postgres.Text(snap.ProductName),
		Qty:             postgres.Int8(snap.Qty),
		UnitPrice:       postgres.Int8(snap.UnitPrice),
		PriceVersion:    postgres.Int8(snap.PriceVersion),
		Amount:          postgres.Int8(snap.Amount),
		Currency:        snap.Currency,
		PaymentDeadline: postgres.Timestamptz(snap.PaymentDeadline),
	})
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("save snapshot for attempt %s: %w", attemptID, errLeaseLost)
	}
	return nil
}

func transitionAttemptToPending(ctx context.Context, q *checkoutdb.Queries, attemptID uuid.UUID, providerPaymentID string) error {
	n, err := q.TransitionAttemptToPending(ctx, checkoutdb.TransitionAttemptToPendingParams{
		ID:                postgres.UUID(attemptID),
		ProviderPaymentID: postgres.Text(providerPaymentID),
	})
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("transition attempt %s to PENDING: %w", attemptID, errLeaseLost)
	}
	return nil
}
