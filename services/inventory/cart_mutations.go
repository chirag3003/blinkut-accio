package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/service"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type quantityResponse struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	Qty           int64     `json:"qty"`
	UnitPrice     int64     `json:"unit_price"`
	ExpiresAt     time.Time `json:"expires_at"`
}

func (h *cartHandler) changeQuantity(c fiber.Ctx) error {
	id, err := uuid.Parse(c.Params("id"))
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	var req struct {
		Qty int64 `json:"qty"`
	}
	if err := service.DecodeStrictJSON(c.Body(), &req); err != nil || req.Qty <= 0 {
		return respondError(c, service.ErrInvalidRequest)
	}
	ctx := c.Context()
	owner := customerID(c)
	var result *quantityResponse
	if err := withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
		var err error
		result, err = changeQuantityTx(ctx, q, id, owner, req.Qty)
		return err
	}); err != nil {
		return respondError(c, err)
	}
	if result == nil {
		return respondError(c, errReservationExpired)
	}
	return c.JSON(result)
}

// A nil result with no error commits expiry before returning a conflict.
func changeQuantityTx(ctx context.Context, q *inventorydb.Queries, id, owner uuid.UUID, qty int64) (*quantityResponse, error) {
	res, err := lockOwnedReservation(ctx, q, id, owner)
	if err != nil {
		return nil, err
	}
	switch res.Status {
	case "ACTIVE":
		if res.ActiveOverdue {
			return nil, expireReservation(ctx, q, id, true)
		}
	case "EXPIRED":
		return nil, errReservationExpired
	case "RELEASED":
		return nil, errReservationReleased
	default:
		return nil, errReservationConflict
	}
	if err := adjustQuantity(ctx, q, res, qty); err != nil {
		return nil, err
	}
	return &quantityResponse{
		ReservationID: id,
		Qty:           qty,
		UnitPrice:     res.UnitPrice,
		ExpiresAt:     res.ExpiresAt.Time.UTC(),
	}, nil
}

func adjustQuantity(ctx context.Context, q *inventorydb.Queries, res inventorydb.LockOwnedReservationRow, qty int64) error {
	delta := res.Qty - qty // Change in available units, not reserved units.
	if delta == 0 {
		return nil
	}
	// The reservation is already locked. Only then touch its stock row.
	var stock stockLevel
	var err error
	var reason string
	if delta < 0 {
		reason = events.QuantityIncreased
		stock, err = reserveStock(ctx, q, res.StoreID, res.ProductID, -delta)
	} else {
		reason = events.QuantityDecreased
		stock, err = returnStock(ctx, q, res.StoreID, res.ProductID, delta)
	}
	if err != nil {
		return err
	}
	if err := q.SetReservationQuantity(ctx, inventorydb.SetReservationQuantityParams{ID: res.ID, Qty: qty}); err != nil {
		return err
	}
	return insertStockAdjustedOutbox(ctx, q, res.StoreID, res.ProductID, stock, res.ID.Bytes, reason, delta)
}

func lockOwnedReservation(ctx context.Context, q *inventorydb.Queries, id, owner uuid.UUID) (inventorydb.LockOwnedReservationRow, error) {
	res, err := q.LockOwnedReservation(ctx, inventorydb.LockOwnedReservationParams{ID: postgres.UUID(id), UserID: postgres.UUID(owner)})
	if errors.Is(err, pgx.ErrNoRows) {
		return res, errReservationNotFound
	}
	return res, err
}

func (h *cartHandler) cancel(c fiber.Ctx) error {
	id, err := uuid.Parse(c.Params("id"))
	if err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	ctx := c.Context()
	owner := customerID(c)
	if err := withTx(ctx, h.critical, func(q *inventorydb.Queries) error {
		res, err := lockOwnedReservation(ctx, q, id, owner)
		if err != nil {
			return err
		}
		switch res.Status {
		case "ACTIVE":
			if res.ActiveOverdue {
				return expireReservation(ctx, q, id, true)
			}
			return releaseReservation(ctx, q, id)
		case "RELEASED", "EXPIRED":
			return nil
		default:
			return errReservationConflict
		}
	}); err != nil {
		return respondError(c, err)
	}
	return c.Status(fiber.StatusNoContent).Send(nil)
}

// releaseReservation requires the caller to have locked and checked an
// unexpired ACTIVE reservation. EndReservation gates the stock return.
func releaseReservation(ctx context.Context, q *inventorydb.Queries, id uuid.UUID) error {
	ended, ok, err := endReservation(ctx, q, id, "RELEASED", false)
	if err != nil || !ok {
		return err
	}
	stock, err := returnStock(ctx, q, ended.StoreID, ended.ProductID, ended.Qty)
	if err != nil {
		return err
	}
	return insertReservationReleasedOutbox(ctx, q, ended.StoreID, ended.ProductID, stock, id, ended.Qty)
}
