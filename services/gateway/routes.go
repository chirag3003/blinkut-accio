package main

import (
	"fmt"

	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App, r *service.Resources) error {
	catalog, err := newProxy(r.Config.CatalogURL, r.Config)
	if err != nil {
		return fmt.Errorf("CATALOG_URL: %w", err)
	}
	app.Hooks().OnPostShutdown(func(error) error {
		catalog.client.CloseIdleConnections()
		return nil
	})
	app.Get("/healthz/catalog", catalog.forward("/healthz"))
	return nil
}
