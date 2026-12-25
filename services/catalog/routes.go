package main

import (
	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App, r *service.Resources) error {
	threshold, err := config.PositiveInt("LOW_STOCK_THRESHOLD", 5)
	if err != nil {
		return err
	}
	pageSize, err := config.PositiveInt("CATALOG_DEFAULT_PAGE_SIZE", 20)
	if err != nil {
		return err
	}
	maxPageSize, err := config.PositiveInt("CATALOG_MAX_PAGE_SIZE", 100)
	if err != nil {
		return err
	}
	internalAuth := auth.NewInternalAuth(r.Config.InternalSecrets)
	h := &catalogHandler{svc: &catalogService{pool: r.Pools["customer"]}}
	app.Post("/internal/eval/setup", internalAuth.Allow("gateway"), h.evalSetup)
	app.Get("/api/stores/:storeId/products", h.storeProducts(int64(threshold), min(pageSize, maxPageSize), maxPageSize, r.Config.ProxyTimeout))
	return nil
}
