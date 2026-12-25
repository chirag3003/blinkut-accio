package main

import (
	"context"
	"fmt"

	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
)

const (
	paymentStatusCreated   = "CREATED"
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
		ID:            pgUUID(attemptID),
		OrderID:       pgUUID(orderID),
		AttemptNumber: attemptNumber,
		ReservationID: pgUUID(reservationID),
	})
}

func saveAttemptSnapshot(ctx context.Context, q *checkoutdb.Queries, attemptID uuid.UUID, snap orderSnapshot) error {
	n, err := q.SaveAttemptSnapshot(ctx, checkoutdb.SaveAttemptSnapshotParams{
		ID:              pgUUID(attemptID),
		StoreID:         pgText(snap.StoreID),
		ProductID:       pgText(snap.ProductID),
		ProductName:     pgText(snap.ProductName),
		Qty:             pgInt8(snap.Qty),
		UnitPrice:       pgInt8(snap.UnitPrice),
		PriceVersion:    pgInt8(snap.PriceVersion),
		Amount:          pgInt8(snap.Amount),
		Currency:        snap.Currency,
		PaymentDeadline: pgTimestamptz(snap.PaymentDeadline),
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
		ID:                pgUUID(attemptID),
		ProviderPaymentID: pgText(providerPaymentID),
	})
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("transition attempt %s to PENDING: %w", attemptID, errLeaseLost)
	}
	return nil
}
