package main

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	"blinkut/internal/auth"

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
	claims, _ := auth.ClaimsFromContext(c.Context())
	userID, err := uuid.Parse(claims.Sub)
	if err != nil {
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
	}

	key := c.Get("Idempotency-Key")
	if strings.TrimSpace(key) == "" || len(key) > maxIdempotencyKeyBytes || !storable(key) {
		return respondError(c, errInvalidRequest)
	}

	body := c.Body()
	var req checkoutRequest
	if err := decodeStrictJSON(body, &req); err != nil || hasNullField(body) {
		return respondError(c, errInvalidRequest)
	}
	resID, err := uuid.Parse(req.ReservationID)
	if err != nil {
		return respondError(c, errInvalidRequest)
	}

	res, err := h.svc.checkout(c.Context(), userID, resID, key)
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(res)
}

func (h *checkoutHandler) handleGetOrder(c fiber.Ctx) error {
	claims, _ := auth.ClaimsFromContext(c.Context())
	userID, err := uuid.Parse(claims.Sub)
	if err != nil {
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
	}
	orderID, err := uuid.Parse(c.Params("id"))
	if err != nil {
		return respondError(c, errOrderNotFound)
	}

	order, err := h.svc.getOrder(c.Context(), userID, orderID)
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(order)
}

func decodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func hasNullField(object []byte) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(object, &fields); err != nil {
		return true
	}
	for _, value := range fields {
		if string(value) == "null" {
			return true
		}
	}
	return false
}

func storable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
