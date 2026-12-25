package main

import (
	"fmt"
	"net/http"

	"blinkut/internal/auth"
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
	revocations := newRevocationStore(
		r.Redis, r.Pools["auth"], signInCfg.StoreTimeout,
		r.Config.JWTAccessTTL+r.Config.JWTClockSkew,
		signInCfg.RevocationSyncInterval, signInCfg.RevocationRetryInterval,
	)
	stopRevocations := revocations.start()
	stopCleanup := startEvalCleanup(r.Pools["auth"], r.Config.EvalCleanupInterval)
	requireCustomer := requireCustomerSession(auth.NewStaticVerifier(signer.PublicKeys(), r.Config.JWTClockSkew), revocations)

	app.Hooks().OnPostShutdown(func(error) error {
		stopRevocations()
		stopCleanup()
		internalClient.CloseIdleConnections()
		catalog.client.CloseIdleConnections()
		inventory.client.CloseIdleConnections()
		checkout.client.CloseIdleConnections()
		return nil
	})

	app.Get("/healthz/catalog", catalog.forward("/healthz"))
	app.Get("/api/stores/:storeId/products", func(c fiber.Ctx) error {
		return catalog.do(c, "/api/stores/"+c.Params("storeId")+"/products")
	})
	app.Get("/.well-known/jwks.json", jwksHandler(signer))
	(&signIn{cfg: signInCfg, redis: r.Redis, pool: r.Pools["auth"], signer: signer, revocations: revocations, requireCustomer: requireCustomer}).register(app)
	app.Post("/api/cart/reserve", requireCustomer, inventory.forward("/api/cart/reserve"))
	app.Get("/api/cart", requireCustomer, inventory.forward("/api/cart"))
	app.Patch("/api/cart/reservations/:id", requireCustomer, inventory.forwardParam("/api/cart/reservations/", "id"))
	app.Delete("/api/cart/reservations/:id", requireCustomer, inventory.forwardParam("/api/cart/reservations/", "id"))
	app.Post("/api/checkout", requireCustomer, checkout.forward("/api/checkout"))
	app.Get("/api/orders/:id", requireCustomer, checkout.forwardParam("/api/orders/", "id"))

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
