package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

type evalSetupRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
}

type evalSetupResponse struct {
	StoreID string          `json:"store_id"`
	Product productSnapshot `json:"product"`
}

type catalogHandler struct {
	svc *catalogService
}

func (h *catalogHandler) evalSetup(c fiber.Ctx) error {
	var req evalSetupRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	if strings.TrimSpace(req.StoreID) == "" || strings.TrimSpace(req.ProductID) == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	snap, err := h.svc.ensureEvalFixtures(c.Context(), req.StoreID, req.ProductID)
	if errors.Is(err, errProductInactive) {
		return c.Status(fiber.StatusConflict).JSON(fiber.Map{"code": "PRODUCT_INACTIVE"})
	}
	if err != nil {
		telemetry.Logger(c.Context()).Error("eval setup failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	return c.JSON(evalSetupResponse{StoreID: req.StoreID, Product: snap})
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
