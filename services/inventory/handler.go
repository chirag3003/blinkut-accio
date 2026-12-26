package main

import (
	"blinkut/internal/service"
	"strings"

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
	if err := service.DecodeStrictJSON(c.Body(), &req); err != nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	if strings.TrimSpace(req.StoreID) == "" || req.Stock == nil || *req.Stock < 0 || req.Product == nil {
		return respondError(c, service.ErrInvalidRequest)
	}
	p := *req.Product
	if strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.Name) == "" || p.Quantity <= 0 ||
		strings.TrimSpace(p.Unit) == "" || p.SellingPrice < 0 || p.PriceVersion < 1 {
		return respondError(c, service.ErrInvalidRequest)
	}
	res, err := h.svc.seedEvalStock(c.Context(), seedEvalInput{
		StoreID: req.StoreID,
		Stock:   *req.Stock,
		Product: p,
	})
	if err != nil {
		return respondError(c, err)
	}
	return c.JSON(res)
}
