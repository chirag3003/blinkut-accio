package main

import (
	"blinkut/internal/telemetry"
	"context"
	"errors"

	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type checkoutResponse struct {
	ID     uuid.UUID `json:"id"`
	Status string    `json:"status"`
}

type checkoutService struct {
	pool      *pgxpool.Pool
	saga      *checkoutSaga
	inventory *inventoryClient
	provider  *mockProvider
}

func (s *checkoutService) checkout(ctx context.Context, userID, resID uuid.UUID, key string) (checkoutResponse, error) {
	reqHash := checkoutFingerprint(resID)

	// Tx 1: Validate key, serialize by reservation, and persist provisional
	// order, attempt, saga, and key before any remote call.
	done, lease, err := s.saga.claimCheckout(ctx, userID, resID, key, reqHash)
	if err != nil {
		return checkoutResponse{}, err
	}
	if done != nil {
		return *done, nil
	}
	telemetry.Annotate(ctx, "order_id", lease.OrderID, "payment_attempt_id", lease.AttemptID)
	return s.initiate(ctx, userID, resID, key, lease)
}

// initiate runs the remaining steps under a lease, up to PAYMENT_INITIATED.
// Requests and the recovery worker both enter here.
func (s *checkoutService) initiate(ctx context.Context, userID, resID uuid.UUID, key string, lease *sagaLease) (checkoutResponse, error) {
	// Step 2: Bind the reservation in Inventory when not yet locked.
	if lease.Step == stepOrderCreated {
		snap, err := s.inventory.bindReservation(ctx, resID, userID, lease.OrderID, lease.AttemptID)
		if err != nil {
			var rej *bindRejection
			if errors.As(err, &rej) {
				var abortErr error
				if lease.IsFirstBind {
					abortErr = s.saga.abortProvisional(ctx, userID, resID, key, lease)
				} else {
					abortErr = s.saga.abortRetryBind(ctx, userID, resID, key, lease, rej.err)
				}
				if abortErr != nil {
					if errors.Is(abortErr, errLeaseLost) {
						return s.saga.resolveAfterLostLease(ctx, userID, key)
					}
					return checkoutResponse{}, abortErr
				}
				return checkoutResponse{}, rej.err
			}
			s.saga.releaseLease(ctx, lease, err)
			return checkoutResponse{}, err
		}
		// Tx 2: Save locked snapshot, advance saga to INVENTORY_LOCKED, and
		// write OrderCreated once on the first bind.
		if err := s.saga.recordInventoryBound(ctx, lease, userID, resID, snap); err != nil {
			if errors.Is(err, errLeaseLost) {
				return s.saga.resolveAfterLostLease(ctx, userID, key)
			}
			s.saga.releaseLease(ctx, lease, err)
			return checkoutResponse{}, err
		}
		lease.Step = stepInventoryLocked
		lease.Amount = snap.Amount
		lease.Currency = snap.Currency
		lease.Deadline = snap.PaymentDeadline
	}

	// Step 3: Initiate durable payment in the embedded mock provider.
	if lease.Step == stepInventoryLocked {
		payment, err := s.provider.initiatePayment(ctx, initiatePaymentRequest{
			OrderID:          lease.OrderID,
			PaymentAttemptID: lease.AttemptID,
			Amount:           lease.Amount,
			Currency:         lease.Currency,
			Deadline:         lease.Deadline,
		})
		if err != nil {
			s.saga.releaseLease(ctx, lease, err)
			return checkoutResponse{}, err
		}
		// Tx 3: Commit PENDING on order and attempt, complete key, and advance
		// saga to PAYMENT_INITIATED.
		if err := s.saga.recordPaymentInitiated(ctx, lease, payment.PaymentID); err != nil {
			if errors.Is(err, errLeaseLost) {
				return s.saga.resolveAfterLostLease(ctx, userID, key)
			}
			s.saga.releaseLease(ctx, lease, err)
			return checkoutResponse{}, err
		}
	}

	return checkoutResponse{ID: lease.OrderID, Status: orderStatusPending}, nil
}

func (s *checkoutService) getOrder(ctx context.Context, userID, orderID uuid.UUID) (orderView, error) {
	return getOrderForCustomer(ctx, checkoutdb.New(s.pool), orderID, userID)
}
