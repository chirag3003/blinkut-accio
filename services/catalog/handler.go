package main

import (
	"blinkut/internal/service"
	"strings"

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
	if err := service.DecodeStrictJSON(c.Body(), &req); err != nil {
		return service.RespondError(c, service.ErrInvalidRequest)
	}
	if strings.TrimSpace(req.StoreID) == "" || strings.TrimSpace(req.ProductID) == "" {
		return service.RespondError(c, service.ErrInvalidRequest)
	}
	snap, err := h.svc.ensureEvalFixtures(c.Context(), req.StoreID, req.ProductID)
	if err != nil {
		return service.RespondError(c, err)
	}
	return c.JSON(evalSetupResponse{StoreID: req.StoreID, Product: snap})
}
