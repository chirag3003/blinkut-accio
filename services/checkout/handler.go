package main

import (
	"blinkut/internal/telemetry"
	"strings"

	"blinkut/internal/auth"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

const maxIdempotencyKeyBytes = 255

type checkoutRequest struct {
	ReservationID string `json:"reservation_id"`
}

type checkoutHandler struct {
	svc *checkoutService
}

func (h *checkoutHandler) handleCheckout(c fiber.Ctx) error {
	userID, _ := auth.CustomerFromContext(c.Context())

	key := c.Get("Idempotency-Key")
	if strings.TrimSpace(key) == "" || len(key) > maxIdempotencyKeyBytes || !service.Storable(key) {
		return service.RespondError(c, service.ErrInvalidRequest)
	}

	body := c.Body()
	var req checkoutRequest
	if err := service.DecodeStrictJSON(body, &req); err != nil || service.HasNullField(body) {
		return service.RespondError(c, service.ErrInvalidRequest)
	}
	resID, err := uuid.Parse(req.ReservationID)
	if err != nil {
		return service.RespondError(c, service.ErrInvalidRequest)
	}

	telemetry.Annotate(c.Context(), "reservation_id", resID)
	res, err := h.svc.checkout(c.Context(), userID, resID, key)
	if err != nil {
		return service.RespondError(c, err)
	}
	telemetry.Annotate(c.Context(), "order_id", res.ID)
	return c.JSON(res)
}

func (h *checkoutHandler) handleGetOrder(c fiber.Ctx) error {
	userID, _ := auth.CustomerFromContext(c.Context())
	orderID, err := uuid.Parse(c.Params("id"))
	if err != nil {
		return service.RespondError(c, errOrderNotFound)
	}

	order, err := h.svc.getOrder(c.Context(), userID, orderID)
	if err != nil {
		return service.RespondError(c, err)
	}
	return c.JSON(order)
}
