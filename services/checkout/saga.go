package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	stepOrderCreated       = "ORDER_CREATED"
	stepInventoryLocked    = "INVENTORY_LOCKED"
	stepPaymentInitiated   = "PAYMENT_INITIATED"
	stepPaymentSucceeded   = "PAYMENT_SUCCEEDED"
	stepInventoryConfirmed = "INVENTORY_CONFIRMED"
)

type sagaLease struct {
	OrderID     uuid.UUID
	AttemptID   uuid.UUID
	SagaID      uuid.UUID
	LeaseOwner  uuid.UUID
	Step        string
	IsFirstBind bool
	Amount      int64
	Currency    string
	Deadline    time.Time
	RetryCount  int32
}

type checkoutSaga struct {
	pool                *pgxpool.Pool
	leaseTTL            time.Duration
	retryBase, retryCap time.Duration
	reconcileAfter      time.Duration
	metrics             *checkoutMetrics
}

// claimCheckout atomically validates the idempotency key and either returns
// an already-completed checkout response or claims a leased saga to advance.
func (s *checkoutSaga) claimCheckout(ctx context.Context, userID, resID uuid.UUID, key string, reqHash []byte) (done *checkoutResponse, lease *sagaLease, err error) {
	err = withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		done, lease = nil, nil
		if err := q.LockIdempotencyKey(ctx, checkoutdb.LockIdempotencyKeyParams{
			UserID:         postgres.UUID(userID),
			IdempotencyKey: key,
		}); err != nil {
			return err
		}

		existingKey, err := q.GetIdempotencyKey(ctx, checkoutdb.GetIdempotencyKeyParams{
			UserID:         postgres.UUID(userID),
			IdempotencyKey: key,
		})
		if err == nil {
			if !bytes.Equal(existingKey.RequestHash, reqHash) {
				return errIdempotencyConflict
			}
			order, err := q.LockOrderByID(ctx, existingKey.OrderID)
			if err != nil {
				return err
			}
			if existingKey.Status == keyStatusCompleted {
				done = &checkoutResponse{ID: order.ID.Bytes, Status: order.Status}
				return nil
			}
			if order.Status != orderStatusProcessing {
				if err := q.CompleteIdempotencyKeysByAttempt(ctx, existingKey.PaymentAttemptID); err != nil {
					return err
				}
				done = &checkoutResponse{ID: order.ID.Bytes, Status: order.Status}
				return nil
			}
			saga, err := q.LockSagaByAttempt(ctx, existingKey.PaymentAttemptID)
			if err != nil {
				return err
			}
			if saga.LeaseActive {
				return errCheckoutInProgress
			}
			owner := uuid.New()
			n, err := q.ClaimSagaLease(ctx, checkoutdb.ClaimSagaLeaseParams{
				ID:           saga.ID,
				LeaseOwner:   postgres.UUID(owner),
				LeaseSeconds: s.leaseTTL.Seconds(),
			})
			if err != nil {
				return err
			}
			if n != 1 {
				return errCheckoutInProgress
			}
			attempt, err := q.GetPaymentAttempt(ctx, existingKey.PaymentAttemptID)
			if err != nil {
				return err
			}
			lease = &sagaLease{
				OrderID:     order.ID.Bytes,
				AttemptID:   existingKey.PaymentAttemptID.Bytes,
				SagaID:      saga.ID.Bytes,
				LeaseOwner:  owner,
				Step:        saga.CurrentStep,
				IsFirstBind: order.EventVersion == 0,
				Amount:      attempt.Amount.Int64,
				Currency:    attempt.Currency,
				Deadline:    attempt.PaymentDeadline.Time,
				RetryCount:  saga.RetryCount,
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		// New key: serialize by reservation so competing keys never create a
		// second order or live attempt.
		if err := q.LockReservationCheckout(ctx, postgres.UUID(resID)); err != nil {
			return err
		}

		order, err := q.LockOrderByReservation(ctx, postgres.UUID(resID))
		if errors.Is(err, pgx.ErrNoRows) {
			orderID := uuid.New()
			attemptID := uuid.New()
			sagaID := uuid.New()
			owner := uuid.New()
			if err := createProvisionalOrder(ctx, q, orderID, userID, resID, attemptID); err != nil {
				return err
			}
			if err := createPaymentAttempt(ctx, q, attemptID, orderID, 1, resID); err != nil {
				return err
			}
			if err := q.InsertSaga(ctx, checkoutdb.InsertSagaParams{
				ID:               postgres.UUID(sagaID),
				OrderID:          postgres.UUID(orderID),
				PaymentAttemptID: postgres.UUID(attemptID),
				CorrelationID:    postgres.Text(telemetry.CorrelationID(ctx)),
				LeaseOwner:       postgres.UUID(owner),
				LeaseSeconds:     s.leaseTTL.Seconds(),
			}); err != nil {
				return err
			}
			if err := q.InsertIdempotencyKey(ctx, checkoutdb.InsertIdempotencyKeyParams{
				UserID:           postgres.UUID(userID),
				IdempotencyKey:   key,
				RequestHash:      reqHash,
				OrderID:          postgres.UUID(orderID),
				PaymentAttemptID: postgres.UUID(attemptID),
				Status:           keyStatusProcessing,
			}); err != nil {
				return err
			}
			lease = &sagaLease{
				OrderID:     orderID,
				AttemptID:   attemptID,
				SagaID:      sagaID,
				LeaseOwner:  owner,
				Step:        stepOrderCreated,
				IsFirstBind: true,
			}
			return nil
		}
		if err != nil {
			return err
		}

		// Existing order for this reservation.
		if order.UserID.Bytes != userID {
			if order.EventVersion == 0 && order.Status == orderStatusProcessing {
				// Ownership has not been verified by Inventory yet; tell the
				// caller to retry once the provisional attempt resolves.
				return errCheckoutInProgress
			}
			return errReservationNotFound
		}

		switch order.Status {
		case orderStatusProcessing:
			return errCheckoutInProgress
		case orderStatusPending, orderStatusConfirmed:
			if order.Status == orderStatusPending {
				attempt, err := q.GetPaymentAttempt(ctx, order.CurrentAttemptID)
				if err != nil {
					return err
				}
				if attempt.PaymentStatus == paymentStatusFailed {
					return errCheckoutInProgress
				}
			}
			attemptID := order.CurrentAttemptID
			if order.FulfillingAttemptID.Valid {
				attemptID = order.FulfillingAttemptID
			}
			if err := q.InsertIdempotencyKey(ctx, checkoutdb.InsertIdempotencyKeyParams{
				UserID:           postgres.UUID(userID),
				IdempotencyKey:   key,
				RequestHash:      reqHash,
				OrderID:          order.ID,
				PaymentAttemptID: attemptID,
				Status:           keyStatusCompleted,
			}); err != nil {
				return err
			}
			done = &checkoutResponse{ID: order.ID.Bytes, Status: order.Status}
			return nil
		case orderStatusPaymentFailed:
			if err := checkRetryAllowed(ctx, q, order); err != nil {
				return err
			}
			lease, err = claimRetryCheckout(ctx, q, order, userID, resID, key, reqHash, s.leaseTTL)
			return err
		case orderStatusExpired:
			return errReservationExpired
		case orderStatusCancelled:
			return errReservationReleased
		default: // Closed, and shown as being refunded.
			end, err := recordedReservationEnd(ctx, q, order.ReservationID)
			if err != nil {
				return err
			}
			if end.eventType == reservationReleased {
				return errReservationReleased
			}
			return errReservationExpired
		}
	})
	return done, lease, err
}

// recordInventoryBound saves the locked reservation snapshot on the attempt
// and order, advances the saga to INVENTORY_LOCKED, and writes OrderCreated
// once on the first bind.
func (s *checkoutSaga) recordInventoryBound(ctx context.Context, lease *sagaLease, userID, resID uuid.UUID, snap orderSnapshot) error {
	corrID := telemetry.CorrelationID(ctx)
	now := time.Now().UTC()
	var first bool
	err := withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		order, err := q.LockOrderByID(ctx, postgres.UUID(lease.OrderID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return errLeaseLost
			}
			return err
		}
		n, err := q.AdvanceSagaStep(ctx, checkoutdb.AdvanceSagaStepParams{
			ID:           postgres.UUID(lease.SagaID),
			ExpectedStep: stepOrderCreated,
			NextStep:     stepInventoryLocked,
			LeaseOwner:   postgres.UUID(lease.LeaseOwner),
		})
		if err != nil {
			return err
		}
		if n != 1 {
			return errLeaseLost
		}
		if err := saveAttemptSnapshot(ctx, q, lease.AttemptID, snap); err != nil {
			return err
		}
		version, created, err := saveOrderBindSnapshot(ctx, q, order, snap)
		if err != nil {
			return err
		}
		first = created
		if created {
			if err := insertOrderCreatedOutbox(ctx, q, lease.OrderID, userID, resID, version, snap, corrID, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && first {
		s.metrics.ordersCreated.Add(ctx, 1)
	}
	return err
}

// recordPaymentInitiated commits PENDING on the order and attempt, advances the
// saga to PAYMENT_INITIATED, clears the lease, and marks the key COMPLETED.
func (s *checkoutSaga) recordPaymentInitiated(ctx context.Context, lease *sagaLease, providerPaymentID string) error {
	return withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		if _, err := q.LockOrderByID(ctx, postgres.UUID(lease.OrderID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return errLeaseLost
			}
			return err
		}
		n, err := q.CompleteInitiationSagaStep(ctx, checkoutdb.CompleteInitiationSagaStepParams{
			ID:             postgres.UUID(lease.SagaID),
			LeaseOwner:     postgres.UUID(lease.LeaseOwner),
			ReconcileAfter: s.reconcileAfter.Seconds(),
		})
		if err != nil {
			return err
		}
		if n != 1 {
			return errLeaseLost
		}
		if err := transitionAttemptToPending(ctx, q, lease.AttemptID, providerPaymentID); err != nil {
			return err
		}
		if err := transitionOrderToPending(ctx, q, lease.OrderID, lease.AttemptID); err != nil {
			return err
		}
		return q.CompleteIdempotencyKeysByAttempt(ctx, postgres.UUID(lease.AttemptID))
	})
}

// abortProvisional removes the provisional key, saga, attempt, and order
// atomically when the first Inventory bind is definitively rejected.
func (s *checkoutSaga) abortProvisional(ctx context.Context, userID, resID uuid.UUID, key string, lease *sagaLease) error {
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
			return nil
		}
		if err != nil {
			return err
		}
		if order.Status != orderStatusProcessing || order.EventVersion != 0 {
			return errLeaseLost
		}
		saga, err := q.LockSagaByAttempt(ctx, postgres.UUID(lease.AttemptID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if saga.CurrentStep != stepOrderCreated || !saga.LeaseOwner.Valid || saga.LeaseOwner.Bytes != lease.LeaseOwner {
			return errLeaseLost
		}
		if err := q.DeleteIdempotencyKeysByOrder(ctx, order.ID); err != nil {
			return err
		}
		if err := q.DeleteSagasByOrder(ctx, order.ID); err != nil {
			return err
		}
		if err := q.DeleteAttemptsByOrder(ctx, order.ID); err != nil {
			return err
		}
		return deleteProvisionalOrder(ctx, q, lease.OrderID)
	})
}

// releaseLease relinquishes ownership after a transient failure so the caller
// can immediately retry the same attempt, and the recovery worker after a backoff.
func (s *checkoutSaga) releaseLease(ctx context.Context, lease *sagaLease, cause error) {
	msg := ""
	if cause != nil {
		msg = cause.Error()
		if len(msg) > 512 {
			msg = msg[:512]
		}
	}
	_ = withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		_, err := q.ReleaseSagaLease(ctx, checkoutdb.ReleaseSagaLeaseParams{
			ID:         postgres.UUID(lease.SagaID),
			LeaseOwner: postgres.UUID(lease.LeaseOwner),
			LastError:  postgres.Text(msg),
			Delay:      resilience.Backoff(s.retryBase, s.retryCap, lease.RetryCount).Seconds(),
		})
		return err
	})
}

// resolveAfterLostLease checks whether another replica completed the same key
// after this request's lease expired.
func (s *checkoutSaga) resolveAfterLostLease(ctx context.Context, userID uuid.UUID, key string) (checkoutResponse, error) {
	var out checkoutResponse
	err := withTx(ctx, s.pool, func(q *checkoutdb.Queries) error {
		row, err := q.GetIdempotencyKey(ctx, checkoutdb.GetIdempotencyKeyParams{
			UserID:         postgres.UUID(userID),
			IdempotencyKey: key,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("idempotency key disappeared: %w", errLeaseLost)
		}
		if err != nil {
			return err
		}
		if row.Status != keyStatusCompleted {
			return errCheckoutInProgress
		}
		order, err := q.LockOrderByID(ctx, row.OrderID)
		if err != nil {
			return err
		}
		out = checkoutResponse{ID: order.ID.Bytes, Status: order.Status}
		return nil
	})
	return out, err
}
