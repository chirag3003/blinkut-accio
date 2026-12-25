package main

import (
	"context"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/service"
	"blinkut/internal/webhook"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App, r *service.Resources) error {
	leaseTTL, err := config.Duration("SAGA_LEASE_DURATION", 30*time.Second)
	if err != nil {
		return err
	}
	mockProfile, err := loadMockProfile()
	if err != nil {
		return err
	}

	receive, err := receiveWebhook(r.Pools["payments"], r.Config.ProxyTimeout)
	if err != nil {
		return err
	}
	app.Post(webhook.Path, receive)

	vCtx, stopVerifier := context.WithCancel(context.Background())
	verifier := auth.NewJWKSVerifier(vCtx, auth.VerifierConfig{
		JWKSURL:            r.Config.JWKSURL,
		RefreshInterval:    r.Config.JWKSRefreshInterval,
		MinRefreshInterval: r.Config.JWKSUnknownKeyCooldown,
		HTTPTimeout:        r.Config.ProxyTimeout,
		ClockSkew:          r.Config.JWTClockSkew,
	})

	invClient := newInventoryClient(r.Config.InventoryURL, r.Config.InternalSecrets["checkout"], r.Config.ProxyTimeout)

	app.Hooks().OnPostShutdown(func(error) error {
		stopVerifier()
		invClient.closeIdleConnections()
		return nil
	})

	svc := &checkoutService{
		pool:      r.Pools["customer"],
		saga:      &checkoutSaga{pool: r.Pools["customer"], leaseTTL: leaseTTL},
		inventory: invClient,
		provider:  newMockProvider(r.Pools["payments"], mockProfile),
	}
	h := &checkoutHandler{svc: svc}

	app.Post("/api/checkout", auth.RequireCustomer(verifier), h.handleCheckout)
	app.Get("/api/orders/:id", auth.RequireCustomer(verifier), h.handleGetOrder)
	return nil
}
