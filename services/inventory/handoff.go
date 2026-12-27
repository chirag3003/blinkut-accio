package main

import (
	"blinkut/internal/telemetry"
	"context"
	"errors"
	"time"

	"blinkut/internal/service"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type bindRequest struct {
	UserID           string `json:"user_id"`
	OrderID          string `json:"order_id"`
	PaymentAttemptID string `json:"payment_attempt_id"`
}

type bindResponse struct {
	ReservationID   uuid.UUID `json:"reservation_id"`
	StoreID         string    `json:"store_id"`
	ProductID       string    `json:"product_id"`
	ProductName     string    `json:"product_name"`
	Qty             int64     `json:"qty"`
	UnitPrice       int64     `json:"unit_price"`
	PriceVersion    int64     `json:"price_version"`
	Amount          int64     `json:"amount"`
	Currency        string    `json:"currency"`
	ExpiresAt       time.Time `json:"expires_at"`
	PaymentDeadline time.Time `json:"payment_deadline"`
}

type handoffHandler struct {
	pool            *pgxpool.Pool
	paymentDeadline time.Duration
	metrics         *inventoryMetrics
}

func (h *handoffHandler) bind(c fiber.Ctx) error {
	resID, err := uuid.Parse(c.Params("id"))
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	var req bindRequest
	if err := service.DecodeStrictJSON(c.Body(), &req); err != nil || service.HasNullField(c.Body()) {
		return respondError(c, service.ErrInvalidRequest)
	}
	userID, err := uuid.Parse(req.UserID)
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	orderID, err := uuid.Parse(req.OrderID)
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	attemptID, err := uuid.Parse(req.PaymentAttemptID)
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}

	telemetry.Annotate(c.Context(), "order_id", orderID, "payment_attempt_id", attemptID)
	res, err := h.bindReservation(c.Context(), resID, userID, orderID, attemptID)
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(res)
}

func (h *handoffHandler) bindReservation(ctx context.Context, resID, userID, orderID, attemptID uuid.UUID) (out bindResponse, err error) {
	err = withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
		out, err = bindReservationTx(ctx, q, resID, userID, orderID, attemptID, h.paymentDeadline)
		return err
	})
	return out, err
}

func bindReservationTx(ctx context.Context, q *inventorydb.Queries, resID, userID, orderID, attemptID uuid.UUID, paymentTTL time.Duration) (bindResponse, error) {
	res, err := lockReservationByID(ctx, q, resID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && res.UserID.Bytes != userID) {
		return bindResponse{}, errReservationNotFound
	}
	if err != nil {
		return bindResponse{}, err
	}

	var deadline time.Time
	switch res.Status {
	case "ACTIVE":
		if res.ActiveOverdue {
			return bindResponse{}, errReservationExpired
		}
		if res.OrderID.Valid && res.OrderID.Bytes != orderID {
			return bindResponse{}, errReservationConflict
		}
		d, err := transitionReservationToPaymentPending(ctx, q, resID, userID, orderID, attemptID, paymentTTL)
		if errors.Is(err, pgx.ErrNoRows) {
			return bindResponse{}, errReservationConflict
		}
		if err != nil {
			return bindResponse{}, err
		}
		deadline = d.UTC()
	case "PAYMENT_PENDING":
		if !res.OrderID.Valid || res.OrderID.Bytes != orderID ||
			!res.PaymentAttemptID.Valid || res.PaymentAttemptID.Bytes != attemptID {
			return bindResponse{}, errReservationConflict
		}
		if res.PaymentOverdue {
			return bindResponse{}, errReservationExpired
		}
		deadline = res.PaymentDeadline.Time.UTC()
	case "EXPIRED":
		return bindResponse{}, errReservationExpired
	case "RELEASED":
		return bindResponse{}, errReservationReleased
	default:
		return bindResponse{}, errReservationConflict
	}

	productName, err := q.GetProductName(ctx, res.ProductID)
	if err != nil {
		return bindResponse{}, err
	}

	return bindResponse{
		ReservationID:   resID,
		StoreID:         res.StoreID,
		ProductID:       res.ProductID,
		ProductName:     productName,
		Qty:             res.Qty,
		UnitPrice:       res.UnitPrice,
		PriceVersion:    res.PriceVersion,
		Amount:          res.Qty * res.UnitPrice,
		Currency:        "INR",
		ExpiresAt:       res.ExpiresAt.Time.UTC(),
		PaymentDeadline: deadline,
	}, nil
}
