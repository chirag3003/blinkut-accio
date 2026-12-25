package main

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

type evalSeedRequest struct {
	StoreID string                  `json:"store_id"`
	Stock   *int64                  `json:"stock"`
	Product *productProjectionInput `json:"product"`
}

type inventoryHandler struct {
	svc *inventoryService
}

func (h *inventoryHandler) evalSeed(c fiber.Ctx) error {
	var req evalSeedRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	if strings.TrimSpace(req.StoreID) == "" || req.Stock == nil || *req.Stock < 0 || req.Product == nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	p := *req.Product
	if strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.Name) == "" || p.Quantity <= 0 ||
		strings.TrimSpace(p.Unit) == "" || p.SellingPrice < 0 || p.PriceVersion < 1 {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	res, err := h.svc.seedEvalStock(c.Context(), seedEvalInput{
		StoreID: req.StoreID,
		Stock:   *req.Stock,
		Product: p,
	})
	if err != nil {
		telemetry.Logger(c.Context()).Error("eval seed failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	return c.JSON(res)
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
