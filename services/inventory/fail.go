package main

import (
	"blinkut/internal/telemetry"
	"errors"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/service"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type failReservationResponse struct {
	Outcome   string    `json:"outcome"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (h *handoffHandler) fail(c fiber.Ctx) error {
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
	var out failReservationResponse
	err = withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
		out = failReservationResponse{}
		r, err := lockReservationByID(ctx, q, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return errReservationNotFound
		}
		if err != nil {
			return err
		}
		if r.OrderID != postgres.UUID(req.OrderID) || r.PaymentAttemptID != postgres.UUID(req.AttemptID) {
			return errReservationConflict
		}
		switch r.Status {
		case "PAYMENT_PENDING":
			exp, err := q.ReopenReservation(ctx, inventorydb.ReopenReservationParams{
				ID:               postgres.UUID(id),
				OrderID:          postgres.UUID(req.OrderID),
				PaymentAttemptID: postgres.UUID(req.AttemptID),
			})
			if err == nil {
				out = failReservationResponse{Outcome: "RESTORED", ExpiresAt: exp.Time.UTC()}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			// Matching pending row could not reopen because expires_at has passed.
			if err := expireReservation(ctx, q, id, false); err != nil {
				return err
			}
			out = failReservationResponse{Outcome: "EXPIRED", ExpiresAt: r.ExpiresAt.Time.UTC()}
			return nil
		case "ACTIVE":
			// Idempotent replay after an earlier /fail reopened this attempt.
			if r.ActiveOverdue {
				if err := expireReservation(ctx, q, id, true); err != nil {
					return err
				}
				out = failReservationResponse{Outcome: "EXPIRED", ExpiresAt: r.ExpiresAt.Time.UTC()}
				return nil
			}
			out = failReservationResponse{Outcome: "RESTORED", ExpiresAt: r.ExpiresAt.Time.UTC()}
			return nil
		case "EXPIRED":
			out = failReservationResponse{Outcome: "EXPIRED", ExpiresAt: r.ExpiresAt.Time.UTC()}
			return nil
		case "RELEASED":
			return errReservationReleased
		default:
			return errReservationConflict
		}
	})
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(out)
}

func (h *handoffHandler) expire(c fiber.Ctx) error {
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
	err = withTx(ctx, h.pool, func(q *inventorydb.Queries) error {
		r, err := lockReservationByID(ctx, q, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return errReservationNotFound
		}
		if err != nil {
			return err
		}
		if r.OrderID != postgres.UUID(req.OrderID) || r.PaymentAttemptID != postgres.UUID(req.AttemptID) {
			return errReservationConflict
		}
		switch r.Status {
		case "PAYMENT_PENDING":
			expired, err := expireReservationResult(ctx, q, id, true)
			if err != nil {
				return err
			}
			if !expired {
				return errReservationNotDue
			}
			return nil
		case "EXPIRED":
			return nil
		case "RELEASED":
			return errReservationReleased
		default:
			return errReservationConflict
		}
	})
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(fiber.Map{"outcome": "EXPIRED"})
}
