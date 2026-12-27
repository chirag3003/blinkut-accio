package main

import (
	"context"
	"fmt"

	"blinkut/internal/auth"
	"blinkut/internal/resilience"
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
	var reservations, cartReads, cartEdits, checkouts, catalogReads, orderReads *resilience.Limiter
	for group, limiter := range map[resilience.Group]**resilience.Limiter{
		resilience.Reservations: &reservations, resilience.CartReads: &cartReads,
		resilience.CartEdits: &cartEdits, resilience.Checkout: &checkouts,
		resilience.Catalog: &catalogReads, resilience.Orders: &orderReads,
	} {
		if *limiter, err = resilience.NewLimiter(group); err != nil {
			return err
		}
	}
	var reserveCircuit, cartCircuit, checkoutCircuit, ordersCircuit, catalogCircuit *resilience.Breaker
	for circuit, breaker := range map[resilience.Circuit]**resilience.Breaker{
		resilience.GatewayReservations: &reserveCircuit, resilience.GatewayCartReads: &cartCircuit,
		resilience.GatewayCheckout: &checkoutCircuit, resilience.GatewayOrderReads: &ordersCircuit,
		resilience.GatewayCatalogReads: &catalogCircuit,
	} {
		if *breaker, err = resilience.NewBreaker(circuit); err != nil {
			return err
		}
	}
	signer, err := loadSigner(r.Config)
	if err != nil {
		return err
	}
	signInCfg, err := loadSignInConfig(r.Config)
	if err != nil {
		return err
	}
	rateLimitCfg, err := loadRateLimitConfig()
	if err != nil {
		return err
	}
	limits, err := newRateLimiter(rateLimitCfg, r.Redis)
	if err != nil {
		return err
	}
	internalClient := auth.NewInternalClient("gateway", r.Config.InternalSecrets["gateway"], r.Config.ProxyTimeout)
	revocations := newRevocationStore(
		r.Redis, r.Pools["auth"], signInCfg.StoreTimeout,
		r.Config.JWTAccessTTL+r.Config.JWTClockSkew,
		signInCfg.RevocationSyncInterval, signInCfg.RevocationRetryInterval,
	)
	revocations.prime(r.Context())
	r.Go(revocations.run)
	r.Go(func(ctx context.Context) { cleanUpEvaluation(ctx, r.Pools["auth"], r.Config.EvalCleanupInterval) })
	requireCustomer := requireCustomerSession(auth.NewStaticVerifier(signer.PublicKeys(), r.Config.JWTClockSkew), revocations)

	// Readiness is the Gateway's own (Flow 09 §9.10), never another service's.
	// The signing keys are loaded by now, or it would not have started.
	r.Require(service.Probe{Name: "signing_keys", Check: func(context.Context) error { return nil }})
	r.Require(service.Probe{Name: "auth_database", Check: r.Pools["auth"].Ping})
	// Redis, with a complete copy of the revocations in it.
	r.Require(service.Probe{Name: "session_store", Check: func(ctx context.Context) error {
		return revocations.check(ctx, "") // No session has an empty ID.
	}})

	r.OnStop(func() {
		internalClient.Close()
		catalog.client.CloseIdleConnections()
		inventory.client.CloseIdleConnections()
		checkout.client.CloseIdleConnections()
	})

	cartCheckoutLimit := limits.middleware("cart_checkout")
	ordersLimit := limits.middleware("orders")
	catalogLimit := limits.middleware("catalog")

	app.Get("/healthz/catalog", catalog.forward("/healthz"))
	products := catalog.via(catalogCircuit)
	cartChanges := inventory.via(reserveCircuit)
	app.Get("/api/locations", catalogLimit, catalogReads.Handler, products.forward("/api/locations"))
	app.Get("/api/products", catalogLimit, catalogReads.Handler, products.forward("/api/products"))
	app.Get("/api/products/:id", catalogLimit, catalogReads.Handler, products.forwardParam("/api/products/", "id"))
	app.Get("/api/stores/:storeId/products", catalogLimit, catalogReads.Handler, func(c fiber.Ctx) error {
		return products.do(c, "/api/stores/"+c.Params("storeId")+"/products")
	})
	app.Get("/api/categories", catalogLimit, catalogReads.Handler, products.forward("/api/categories"))
	app.Get("/.well-known/jwks.json", jwksHandler(signer))
	(&signIn{
		cfg:             signInCfg,
		redis:           r.Redis,
		pool:            r.Pools["auth"],
		signer:          signer,
		revocations:     revocations,
		requireCustomer: requireCustomer,
		proxies:         rateLimitCfg.TrustedProxies,
	}).register(app)
	app.Post("/api/cart/reserve", requireCustomer, cartCheckoutLimit, reservations.Handler, cartChanges.forward("/api/cart/reserve"))
	app.Get("/api/cart", requireCustomer, cartCheckoutLimit, cartReads.Handler, inventory.via(cartCircuit).forward("/api/cart"))
	app.Post("/api/cart/revalidate", requireCustomer, cartCheckoutLimit, reservations.Handler, cartChanges.forward("/api/cart/revalidate"))
	app.Patch("/api/cart/reservations/:id", requireCustomer, cartCheckoutLimit, cartEdits.Handler, cartChanges.forwardParam("/api/cart/reservations/", "id"))
	app.Delete("/api/cart/reservations/:id", requireCustomer, cartCheckoutLimit, cartEdits.Handler, cartChanges.forwardParam("/api/cart/reservations/", "id"))
	app.Post("/api/checkout", requireCustomer, cartCheckoutLimit, checkouts.Handler, checkout.via(checkoutCircuit).forward("/api/checkout"))
	app.Get("/api/orders/:id", requireCustomer, ordersLimit, orderReads.Handler, checkout.via(ordersCircuit).forwardParam("/api/orders/", "id"))

	if r.Config.EvalEnabled {
		eval := &evalHandler{
			pool:         r.Pools["auth"],
			signer:       signer,
			catalogURL:   catalog.origin,
			inventoryURL: inventory.origin,
			internal:     internalClient,
			accessTTL:    r.Config.JWTAccessTTL,
		}
		app.Post("/api/eval/setup", eval.setup)
	}
	return registerWebhook(app, r)
}
