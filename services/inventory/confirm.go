package main

import (
	"errors"
	"fmt"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (h *handoffHandler) confirm(c fiber.Ctx) error {
	id, err := uuid.Parse(c.Params("id"))
	var req struct {
		OrderID   uuid.UUID `json:"order_id"`
		AttemptID uuid.UUID `json:"payment_attempt_id"`
	}
	if err != nil || service.DecodeStrictJSON(c.Body(), &req) != nil || req.OrderID == uuid.Nil || req.AttemptID == uuid.Nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	ctx := c.Context()
	telemetry.Annotate(ctx, "order_id", req.OrderID, "payment_attempt_id", req.AttemptID)
	var expired, didExpire, confirmed bool
	err = withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
		expired, didExpire, confirmed = false, false, false
		r, err := lockReservationByID(ctx, q, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return errReservationNotFound
		}
		if err != nil {
			return err
		}
		switch r.Status {
		case "EXPIRED":
			return errReservationExpired
		case "RELEASED":
			return errReservationReleased
		}
		if r.OrderID != postgres.UUID(req.OrderID) || r.PaymentAttemptID != postgres.UUID(req.AttemptID) {
			return errReservationConflict
		}
		if r.Status == "CONFIRMED" {
			return nil // Same attempt, even after its deadline.
		}
		if r.Status != "PAYMENT_PENDING" {
			return errReservationConflict
		}
		ended, ok, err := endReservation(ctx, q, id, "CONFIRMED", false)
		if err != nil {
			return err
		}
		if !ok {
			// We hold the matching pending row, so only its deadline can
			// have prevented confirmation. Commit expiry before returning 409.
			expired = true
			didExpire, err = expireReservationResult(ctx, q, id, true)
			return err
		}
		stock, err := q.SellReservedStock(ctx, inventorydb.SellReservedStockParams{
			StoreID: ended.StoreID, ProductID: ended.ProductID, Qty: ended.Qty,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: sell reserved stock underflow", errStockInvariant)
		}
		if err != nil {
			return err
		}
		env, err := events.NewStockConfirmed(ended.StoreID, ended.ProductID, stock.Version, id, ended.Qty, stock.Available, telemetry.CorrelationID(ctx), time.Now())
		if err != nil {
			return err
		}
		if err := insertInventoryOutbox(ctx, q, env, events.RoutingStockConfirmed); err != nil {
			return err
		}
		confirmed = true
		return nil
	})
	if err != nil {
		h.metrics.recordStockError(ctx, err)
		return respondError(c, err)
	}
	if confirmed {
		h.metrics.confirmed.Add(ctx, 1)
	}
	if didExpire {
		h.metrics.expired.Add(ctx, 1)
	}
	if expired {
		return respondError(c, errReservationExpired)
	}
	return c.SendStatus(200)
}
