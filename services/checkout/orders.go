package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"blinkut/internal/postgres"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	orderStatusProcessing    = "PROCESSING"
	orderStatusPending       = "PENDING"
	orderStatusPaymentFailed = "PAYMENT_FAILED"
	orderStatusConfirmed     = "CONFIRMED"
	orderStatusExpired       = "EXPIRED"
	orderStatusCancelled     = "CANCELLED"
)

type orderSnapshot struct {
	StoreID              string
	ProductID            string
	ProductName          string
	Qty                  int64
	UnitPrice            int64
	PriceVersion         int64
	Amount               int64
	Currency             string
	ReservationExpiresAt time.Time
	PaymentDeadline      time.Time
}

type orderView struct {
	ID            uuid.UUID  `json:"id"`
	Status        string     `json:"status"`
	ReservationID uuid.UUID  `json:"reservation_id"`
	StoreID       *string    `json:"store_id,omitempty"`
	ProductID     *string    `json:"product_id,omitempty"`
	Qty           *int64     `json:"qty,omitempty"`
	UnitPrice     *int64     `json:"unit_price,omitempty"`
	Amount        *int64     `json:"amount,omitempty"`
	Currency      string     `json:"currency"`
	PaymentStatus string     `json:"payment_status"`
	RefundStatus  string     `json:"refund_status"`
	CreatedAt     time.Time  `json:"created_at"`
	ConfirmedAt   *time.Time `json:"confirmed_at,omitempty"`
}

func createProvisionalOrder(ctx context.Context, q *checkoutdb.Queries, orderID, userID, reservationID, attemptID uuid.UUID) error {
	return q.InsertProvisionalOrder(ctx, checkoutdb.InsertProvisionalOrderParams{
		ID:            postgres.UUID(orderID),
		UserID:        postgres.UUID(userID),
		ReservationID: postgres.UUID(reservationID),
		AttemptID:     postgres.UUID(attemptID),
	})
}

// saveOrderBindSnapshot persists the bound reservation snapshot onto the order.
// On the first bind (event_version == 0), it increments event_version to 1 and
// reports created = true so the caller emits OrderCreated in the same tx.
func saveOrderBindSnapshot(ctx context.Context, q *checkoutdb.Queries, order checkoutdb.CheckoutOrder, snap orderSnapshot) (eventVersion int64, created bool, err error) {
	if order.EventVersion == 0 {
		v, err := q.SaveOrderSnapshotOnFirstBind(ctx, checkoutdb.SaveOrderSnapshotOnFirstBindParams{
			ID:                   order.ID,
			StoreID:              postgres.Text(snap.StoreID),
			ProductID:            postgres.Text(snap.ProductID),
			ProductName:          postgres.Text(snap.ProductName),
			Qty:                  postgres.Int8(snap.Qty),
			UnitPrice:            postgres.Int8(snap.UnitPrice),
			PriceVersion:         postgres.Int8(snap.PriceVersion),
			Amount:               postgres.Int8(snap.Amount),
			Currency:             snap.Currency,
			ReservationExpiresAt: postgres.Timestamptz(snap.ReservationExpiresAt),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, errLeaseLost
		}
		return v, err == nil, err
	}
	n, err := q.UpdateOrderSnapshot(ctx, checkoutdb.UpdateOrderSnapshotParams{
		ID:                   order.ID,
		StoreID:              postgres.Text(snap.StoreID),
		ProductID:            postgres.Text(snap.ProductID),
		ProductName:          postgres.Text(snap.ProductName),
		Qty:                  postgres.Int8(snap.Qty),
		UnitPrice:            postgres.Int8(snap.UnitPrice),
		PriceVersion:         postgres.Int8(snap.PriceVersion),
		Amount:               postgres.Int8(snap.Amount),
		Currency:             snap.Currency,
		ReservationExpiresAt: postgres.Timestamptz(snap.ReservationExpiresAt),
	})
	if err != nil {
		return 0, false, err
	}
	if n != 1 {
		return 0, false, errLeaseLost
	}
	return order.EventVersion, false, nil
}

func transitionOrderToPending(ctx context.Context, q *checkoutdb.Queries, orderID, attemptID uuid.UUID) error {
	n, err := q.TransitionOrderToPending(ctx, checkoutdb.TransitionOrderToPendingParams{
		ID:        postgres.UUID(orderID),
		AttemptID: postgres.UUID(attemptID),
	})
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("transition order %s to PENDING: %w", orderID, errLeaseLost)
	}
	return nil
}

func deleteProvisionalOrder(ctx context.Context, q *checkoutdb.Queries, orderID uuid.UUID) error {
	n, err := q.DeleteProvisionalOrder(ctx, postgres.UUID(orderID))
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("delete provisional order %s: %w", orderID, errLeaseLost)
	}
	return nil
}

func getOrderForCustomer(ctx context.Context, q *checkoutdb.Queries, orderID, userID uuid.UUID) (orderView, error) {
	row, err := q.GetOrderForCustomer(ctx, checkoutdb.GetOrderForCustomerParams{
		ID:     postgres.UUID(orderID),
		UserID: postgres.UUID(userID),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return orderView{}, errOrderNotFound
	}
	if err != nil {
		return orderView{}, err
	}
	view := orderView{
		ID:            row.ID.Bytes,
		Status:        row.Status,
		ReservationID: row.ReservationID.Bytes,
		Currency:      row.Currency,
		PaymentStatus: row.PaymentStatus,
		RefundStatus:  row.RefundStatus,
		CreatedAt:     row.CreatedAt.Time.UTC(),
	}
	if row.StoreID.Valid {
		s := row.StoreID.String
		view.StoreID = &s
	}
	if row.ProductID.Valid {
		s := row.ProductID.String
		view.ProductID = &s
	}
	if row.Qty.Valid {
		v := row.Qty.Int64
		view.Qty = &v
	}
	if row.UnitPrice.Valid {
		v := row.UnitPrice.Int64
		view.UnitPrice = &v
	}
	if row.Amount.Valid {
		v := row.Amount.Int64
		view.Amount = &v
	}
	if row.ConfirmedAt.Valid {
		t := row.ConfirmedAt.Time.UTC()
		view.ConfirmedAt = &t
	}
	return view, nil
}
