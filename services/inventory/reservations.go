package main

import (
	"context"
	"errors"
	"time"

	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// lockLiveReservation locks and returns the customer's live hold on a product,
// or pgx.ErrNoRows. Overdue is judged by the database clock after the lock.
func lockLiveReservation(ctx context.Context, q *inventorydb.Queries, userID uuid.UUID, productID string) (inventorydb.LockLiveReservationRow, error) {
	return q.LockLiveReservation(ctx, inventorydb.LockLiveReservationParams{UserID: pgUUID(userID), ProductID: productID})
}

// endReservation moves a live reservation to a final status. ok is false if it
// was no longer live, or onlyIfDue and not overdue. Only the caller that gets
// true may move its units.
func endReservation(ctx context.Context, q *inventorydb.Queries, id uuid.UUID, status string, onlyIfDue bool) (ended inventorydb.EndReservationRow, ok bool, err error) {
	ended, err = q.EndReservation(ctx, inventorydb.EndReservationParams{ID: pgUUID(id), Status: status, OnlyIfDue: onlyIfDue})
	if errors.Is(err, pgx.ErrNoRows) {
		return ended, false, nil
	}
	return ended, err == nil, err
}

type newReservation struct {
	UserID             uuid.UUID
	StoreID, ProductID string
	Qty                int64
	UnitPrice          int64
	PriceVersion       int64
	TTL                time.Duration
}

// claimReservation takes the customer's live slot for the product and returns
// the new hold's deadline. ok is false if another request holds the slot. The
// caller must then debit the stock.
func claimReservation(ctx context.Context, q *inventorydb.Queries, r newReservation) (id uuid.UUID, expiresAt time.Time, ok bool, err error) {
	id = uuid.New()
	deadline, err := q.ClaimReservation(ctx, inventorydb.ClaimReservationParams{
		ID:           pgUUID(id),
		UserID:       pgUUID(r.UserID),
		StoreID:      r.StoreID,
		ProductID:    r.ProductID,
		Qty:          r.Qty,
		UnitPrice:    r.UnitPrice,
		PriceVersion: r.PriceVersion,
		TtlSeconds:   r.TTL.Seconds(),
	})
	if isPgError(err, "23503") {
		// No stock row exists for this store and product.
		return uuid.Nil, expiresAt, false, errInsufficientStock
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return id, expiresAt, false, nil
	}
	return id, deadline.Time, err == nil, err
}

// repriceReservation corrects the price of a hold claimed in this transaction.
func repriceReservation(ctx context.Context, q *inventorydb.Queries, id uuid.UUID, price inventorydb.GetReservationPriceRow) error {
	return q.RepriceReservation(ctx, inventorydb.RepriceReservationParams{
		ID: pgUUID(id), UnitPrice: price.SellingPrice, PriceVersion: price.Version,
	})
}

func lockReservationByID(ctx context.Context, q *inventorydb.Queries, id uuid.UUID) (inventorydb.LockReservationByIDRow, error) {
	return q.LockReservationByID(ctx, pgUUID(id))
}

func transitionReservationToPaymentPending(ctx context.Context, q *inventorydb.Queries, id, userID, orderID, attemptID uuid.UUID, paymentTTL time.Duration) (time.Time, error) {
	deadline, err := q.BindReservation(ctx, inventorydb.BindReservationParams{
		ID:                pgUUID(id),
		UserID:            pgUUID(userID),
		OrderID:           pgUUID(orderID),
		PaymentAttemptID:  pgUUID(attemptID),
		PaymentTtlSeconds: paymentTTL.Seconds(),
	})
	if err != nil {
		return time.Time{}, err
	}
	return deadline.Time, nil
}

func pgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}
