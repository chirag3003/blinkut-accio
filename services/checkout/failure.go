package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"blinkut/internal/events"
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

type failInventoryResult struct {
	Outcome   string    `json:"outcome"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (c *inventoryClient) failPayment(ctx context.Context, resID, orderID, attemptID uuid.UUID) (failInventoryResult, error) {
	var out failInventoryResult
	body := map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID}
	err := c.command(ctx, c.release, resID, "fail", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			if err := json.Unmarshal(raw, &out); err != nil {
				return fmt.Errorf("decode inventory fail response: %w", err)
			}
			if out.Outcome != "RESTORED" && out.Outcome != "EXPIRED" {
				return fmt.Errorf("unexpected inventory fail outcome %q", out.Outcome)
			}
			return nil
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(raw, &body)
			switch body.Code {
			case "RESERVATION_RELEASED":
				return errReservationReleased
			case "RESERVATION_CONFLICT":
				return errReservationConflict
			}
		case http.StatusNotFound:
			return errReservationNotFound
		}
		return fmt.Errorf("inventory fail returned %d", status)
	})
	if err != nil {
		return failInventoryResult{}, err
	}
	return out, nil
}

func applyPaymentFailed(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt) error {
	// Duplicate or stale failures change nothing, and a failure never undoes a capture.
	if a.PaymentStatus == paymentStatusSucceeded ||
		a.PaymentStatus == paymentStatusFailed ||
		a.PaymentStatus == paymentStatusTimedOut {
		return nil
	}
	if o.CurrentAttemptID != a.ID || o.Status != orderStatusPending || a.PaymentStatus != paymentStatusPending {
		return nil
	}
	if err := requireOne(q.RecordPaymentFailure(ctx, a.ID)); err != nil {
		return err
	}
	return requireOne(q.RecordFailedSaga(ctx, checkoutdb.RecordFailedSagaParams{
		AttemptID:     a.ID,
		CorrelationID: postgres.Text(telemetry.CorrelationID(ctx)),
	}))
}

func (w *outcomeWorker) compensateFailures(ctx context.Context) error {
	rows, err := checkoutdb.New(w.pool).ClaimFailureCompensations(ctx, checkoutdb.ClaimFailureCompensationsParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	for _, row := range rows {
		jobs.Go(func() { w.compensateFailure(telemetry.WithCorrelationID(ctx, row.CorrelationID.String), row) })
	}
	jobs.Wait()
	return nil
}

func (w *outcomeWorker) compensateFailure(ctx context.Context, s checkoutdb.ClaimFailureCompensationsRow) {
	res, err := w.inventory.failPayment(ctx, s.ReservationID.Bytes, s.OrderID.Bytes, s.PaymentAttemptID.Bytes)
	if errors.Is(err, errReservationReleased) {
		// Cancelled after an earlier /fail reopened it, before we saved that.
		res, err = failInventoryResult{Outcome: "RELEASED"}, nil
	}
	if err == nil {
		now := time.Now().UTC()
		err = withTx(ctx, w.pool, func(q *checkoutdb.Queries) error {
			var order checkoutdb.CheckoutOrder
			var err error
			if res.Outcome != "EXPIRED" {
				order, err = q.FailOrderRetryable(ctx, checkoutdb.FailOrderRetryableParams{
					ID: s.OrderID, AttemptID: s.PaymentAttemptID,
				})
			} else {
				order, err = q.ExpireOrderOnFailure(ctx, checkoutdb.ExpireOrderOnFailureParams{
					ID: s.OrderID, AttemptID: s.PaymentAttemptID,
				})
			}
			if errors.Is(err, pgx.ErrNoRows) {
				return errLeaseLost
			}
			if err != nil {
				return err
			}
			attempt, err := q.GetPaymentAttempt(ctx, s.PaymentAttemptID)
			if err != nil {
				return err
			}
			if err := requireOne(q.CompleteFailureCompensation(ctx, checkoutdb.CompleteFailureCompensationParams{
				ID: s.ID, Owner: s.LeaseOwner,
			})); err != nil {
				return err
			}
			expiresAt := res.ExpiresAt.UTC()
			if order.ReservationExpiresAt.Valid {
				expiresAt = order.ReservationExpiresAt.Time.UTC()
			}
			if res.Outcome != "EXPIRED" {
				end, err := recordedReservationEnd(ctx, q, order.ReservationID)
				if err != nil {
					return err
				}
				if res.Outcome == "RELEASED" {
					end.eventType = reservationReleased
				}
				retryable := end.eventType == ""
				if err := insertPaymentFailedOutbox(ctx, q, order, attempt, retryable, order.EventVersion, expiresAt, now); err != nil || retryable {
					return err
				}
				return closeRetryableOrder(ctx, q, order.ID, end)
			}
			if err := insertPaymentFailedOutbox(ctx, q, order, attempt, false, order.EventVersion-1, expiresAt, now); err != nil {
				return err
			}
			if err := q.ShowRefundOnClosedOrder(ctx, order.ID); err != nil {
				return err
			}
			return insertOrderExpiredOutbox(ctx, q, order, order.EventVersion, uuid.Nil, now)
		})
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, errLeaseLost) {
		return
	}
	reason := "failure compensation deferred"
	var conflict *service.Rejection
	if errors.As(err, &conflict) {
		reason = conflict.Code
	}
	_, retryErr := checkoutdb.New(w.pool).RetryFailureCompensation(ctx, checkoutdb.RetryFailureCompensationParams{
		ID: s.ID, Owner: s.LeaseOwner, LastError: postgres.Text(reason),
		Delay: resilience.Backoff(w.retryBase, w.retryCap, s.RetryCount).Seconds(),
	})
	telemetry.Logger(ctx).Warn("failure compensation deferred", "reason", reason, "retry_saved", retryErr == nil)
}

func insertPaymentFailedOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, a checkoutdb.CheckoutPaymentAttempt, retryEligible bool, version int64, expiresAt, now time.Time) error {
	exp := expiresAt.UTC().Format(time.RFC3339Nano)
	data := attemptEventData(o, a)
	data.RetryEligible, data.ExpiresAt = &retryEligible, &exp
	env, err := events.NewPaymentFailed(version, data, telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingPaymentFailed)
}

func insertOrderExpiredOutbox(ctx context.Context, q *checkoutdb.Queries, o checkoutdb.CheckoutOrder, version int64, cause uuid.UUID, now time.Time) error {
	env, err := events.NewOrderExpired(version, orderEventData(o), telemetry.CorrelationID(ctx), now)
	if err != nil {
		return err
	}
	if cause != uuid.Nil {
		env.CausationID = &cause
	}
	return insertCheckoutOutbox(ctx, q, env, events.RoutingOrderExpired)
}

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

var errReservationNotDue = errors.New("reservation payment deadline not yet due")

func (c *inventoryClient) expirePayment(ctx context.Context, resID, orderID, attemptID uuid.UUID) error {
	body := map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID}
	return c.command(ctx, c.release, resID, "expire", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			return nil
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(raw, &body)
			switch body.Code {
			case "RESERVATION_NOT_DUE":
				return errReservationNotDue
			case "RESERVATION_RELEASED":
				return errReservationReleased
			case "RESERVATION_CONFLICT":
				return errReservationConflict
			}
		case http.StatusNotFound:
			return errReservationNotFound
		}
		return fmt.Errorf("inventory expire returned %d", status)
	})
}

func (w *outcomeWorker) expireTimedOutPayments(ctx context.Context) error {
	rows, err := checkoutdb.New(w.pool).ClaimTimedOutPayments(ctx, checkoutdb.ClaimTimedOutPaymentsParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	for _, row := range rows {
		jobs.Go(func() { w.expireTimedOutPayment(telemetry.WithCorrelationID(ctx, row.CorrelationID.String), row) })
	}
	jobs.Wait()
	return nil
}

func (w *outcomeWorker) expireTimedOutPayment(ctx context.Context, s checkoutdb.ClaimTimedOutPaymentsRow) {
	err := expireUnpaidOrder(ctx, w.pool, w.inventory, unpaidSaga{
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
func expireUnpaidOrder(ctx context.Context, pool *pgxpool.Pool, inventory *inventoryClient, s unpaidSaga) error {
	if err := inventory.expirePayment(ctx, s.reservation.Bytes, s.order.Bytes, s.attempt.Bytes); err != nil {
		return err
	}
	return withTx(ctx, pool, func(q *checkoutdb.Queries) error {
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
		if err := q.ShowRefundOnClosedOrder(ctx, order.ID); err != nil {
			return err
		}
		end, err := recordedReservationEnd(ctx, q, order.ReservationID)
		if err != nil {
			return err
		}
		return insertOrderExpiredOutbox(ctx, q, order, order.EventVersion, end.eventID, time.Now().UTC())
	})
}
