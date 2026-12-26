package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func claimRetryCheckout(ctx context.Context, q *checkoutdb.Queries, order checkoutdb.CheckoutOrder, userID, resID uuid.UUID, key string, reqHash []byte, leaseTTL time.Duration) (*sagaLease, error) {
	nextNum, err := q.NextAttemptNumber(ctx, order.ID)
	if err != nil {
		return nil, err
	}
	attemptID := uuid.New()
	sagaID := uuid.New()
	owner := uuid.New()
	if err := createPaymentAttempt(ctx, q, attemptID, order.ID.Bytes, nextNum, resID); err != nil {
		return nil, err
	}
	if err := requireOne(q.StartOrderRetry(ctx, checkoutdb.StartOrderRetryParams{
		ID:        order.ID,
		AttemptID: postgres.UUID(attemptID),
	})); err != nil {
		return nil, err
	}
	if err := q.InsertSaga(ctx, checkoutdb.InsertSagaParams{
		ID:               postgres.UUID(sagaID),
		OrderID:          order.ID,
		PaymentAttemptID: postgres.UUID(attemptID),
		CorrelationID:    postgres.Text(telemetry.CorrelationID(ctx)),
		LeaseOwner:       postgres.UUID(owner),
		LeaseSeconds:     leaseTTL.Seconds(),
	}); err != nil {
		return nil, err
	}
	if err := q.InsertIdempotencyKey(ctx, checkoutdb.InsertIdempotencyKeyParams{
		UserID:           postgres.UUID(userID),
		IdempotencyKey:   key,
		RequestHash:      reqHash,
		OrderID:          order.ID,
		PaymentAttemptID: postgres.UUID(attemptID),
		Status:           keyStatusProcessing,
	}); err != nil {
		return nil, err
	}
	return &sagaLease{
		OrderID:     order.ID.Bytes,
		AttemptID:   attemptID,
		SagaID:      sagaID,
		LeaseOwner:  owner,
		Step:        stepOrderCreated,
		IsFirstBind: false,
	}, nil
}

// abortRetryBind removes an uninitiated retry attempt when Inventory
// definitively rejects its bind, restoring the previous attempt on the order
// and closing the order if the reservation has ended.
func (s *checkoutSaga) abortRetryBind(ctx context.Context, userID, resID uuid.UUID, key string, lease *sagaLease, cause *service.Rejection) error {
	now := time.Now().UTC()
	return withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		if err := q.LockIdempotencyKey(ctx, checkoutdb.LockIdempotencyKeyParams{
			UserID:         postgres.UUID(userID),
			IdempotencyKey: key,
		}); err != nil {
			return err
		}
		if err := q.LockReservationCheckout(ctx, postgres.UUID(resID)); err != nil {
			return err
		}
		order, err := q.LockOrderByID(ctx, postgres.UUID(lease.OrderID))
		if errors.Is(err, pgx.ErrNoRows) {
			return errLeaseLost
		}
		if err != nil {
			return err
		}
		if order.Status != orderStatusProcessing || order.CurrentAttemptID.Bytes != lease.AttemptID {
			return errLeaseLost
		}
		saga, err := q.LockSagaByAttempt(ctx, postgres.UUID(lease.AttemptID))
		if errors.Is(err, pgx.ErrNoRows) {
			return errLeaseLost
		}
		if err != nil {
			return err
		}
		if saga.CurrentStep != stepOrderCreated || !saga.LeaseOwner.Valid || saga.LeaseOwner.Bytes != lease.LeaseOwner {
			return errLeaseLost
		}
		prevAttemptID, err := q.PreviousPaymentAttemptID(ctx, checkoutdb.PreviousPaymentAttemptIDParams{
			OrderID:   order.ID,
			AttemptID: postgres.UUID(lease.AttemptID),
		})
		if err != nil {
			return err
		}
		if err := q.DeleteIdempotencyKeysByAttempt(ctx, postgres.UUID(lease.AttemptID)); err != nil {
			return err
		}
		if err := q.DeleteSagaByAttempt(ctx, postgres.UUID(lease.AttemptID)); err != nil {
			return err
		}
		if err := requireOne(q.DeletePaymentAttempt(ctx, postgres.UUID(lease.AttemptID))); err != nil {
			return err
		}
		if errors.Is(cause, errReservationExpired) {
			updated, err := q.ExpireOrderAfterRetryAbort(ctx, checkoutdb.ExpireOrderAfterRetryAbortParams{
				ID:                order.ID,
				AttemptID:         postgres.UUID(lease.AttemptID),
				PreviousAttemptID: prevAttemptID,
			})
			if errors.Is(err, pgx.ErrNoRows) {
				return errLeaseLost
			}
			if err != nil {
				return err
			}
			if err := q.ShowRefundOnClosedOrder(ctx, updated.ID); err != nil {
				return err
			}
			return insertOrderExpiredOutbox(ctx, q, updated, updated.EventVersion, uuid.Nil, now)
		}
		if err := requireOne(q.RestoreOrderAfterRetryAbort(ctx, checkoutdb.RestoreOrderAfterRetryAbortParams{
			ID:                order.ID,
			AttemptID:         postgres.UUID(lease.AttemptID),
			PreviousAttemptID: prevAttemptID,
		})); err != nil {
			return err
		}
		end, err := recordedReservationEnd(ctx, q, order.ReservationID)
		if err != nil {
			return err
		}
		if errors.Is(cause, errReservationReleased) {
			end.eventType = reservationReleased
		}
		if end.eventType == "" {
			return nil
		}
		return closeRetryableOrder(ctx, q, order.ID, end)
	})
}
