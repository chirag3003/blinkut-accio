package main

import (
	"fmt"
	"net/http"

	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App, r *service.Resources) error {
	catalog, err := newProxy(r.Config.CatalogURL, r.Config)
	if err != nil {
		return fmt.Errorf("CATALOG_URL: %w", err)
	}
	inventory, err := newProxy(r.Config.InventoryURL, r.Config)
	if err != nil {
		return fmt.Errorf("INVENTORY_URL: %w", err)
	}
	checkout, err := newProxy(r.Config.CheckoutURL, r.Config)
	if err != nil {
		return fmt.Errorf("CHECKOUT_URL: %w", err)
	}
	signer, err := loadSigner(r.Config)
	if err != nil {
		return err
	}
	signInCfg, err := loadSignInConfig(r.Config)
	if err != nil {
		return err
	}
	internalClient := &http.Client{Timeout: r.Config.ProxyTimeout}
	stopCleanup := startEvalCleanup(r.Pools["auth"], r.Config.EvalCleanupInterval)

	app.Hooks().OnPostShutdown(func(error) error {
		stopCleanup()
		internalClient.CloseIdleConnections()
		catalog.client.CloseIdleConnections()
		inventory.client.CloseIdleConnections()
		checkout.client.CloseIdleConnections()
		return nil
	})

	app.Get("/healthz/catalog", catalog.forward("/healthz"))
	app.Get("/.well-known/jwks.json", jwksHandler(signer))
	(&signIn{cfg: signInCfg, redis: r.Redis, pool: r.Pools["auth"], signer: signer}).register(app)
	app.Post("/api/cart/reserve", inventory.forward("/api/cart/reserve"))
	app.Post("/api/checkout", checkout.forward("/api/checkout"))
	app.Get("/api/orders/:id", checkout.forwardParam("/api/orders/", "id"))

	if r.Config.EvalEnabled {
		eval := &evalHandler{
			pool:          r.Pools["auth"],
			signer:        signer,
			catalogURL:    catalog.origin,
			inventoryURL:  inventory.origin,
			gatewaySecret: r.Config.InternalSecrets["gateway"],
			client:        internalClient,
			accessTTL:     r.Config.JWTAccessTTL,
		}
		app.Post("/api/eval/setup", eval.setup)
	}
	return registerWebhook(app, r.Config)
}
