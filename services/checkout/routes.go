package main

import (
	"context"
	"sync"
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
	provider, err := newMockProvider(r.Pools["payments"])
	if err != nil {
		return err
	}

	dispatcher, err := newDispatcher(r.Pools["payments"])
	if err != nil {
		return err
	}
	receive, err := receiveWebhook(r.Pools["payments"], r.Config.ProxyTimeout, dispatcher.secret)
	if err != nil {
		return err
	}
	app.Post(webhook.Path, receive)

	invClient := newInventoryClient(r.Config.InventoryURL, r.Config.InternalSecrets["checkout"], r.Config.ProxyTimeout)
	worker, err := newOutcomeWorker(r.Pools["payments"], invClient, leaseTTL)
	if err != nil {
		return err
	}

	vCtx, stopVerifier := context.WithCancel(context.Background())
	verifier := auth.NewJWKSVerifier(vCtx, auth.VerifierConfig{
		JWKSURL:            r.Config.JWKSURL,
		RefreshInterval:    r.Config.JWKSRefreshInterval,
		MinRefreshInterval: r.Config.JWKSUnknownKeyCooldown,
		HTTPTimeout:        r.Config.ProxyTimeout,
		ClockSkew:          r.Config.JWTClockSkew,
	})

	var workers sync.WaitGroup
	workers.Go(func() { scan(vCtx, dispatcher.interval, dispatcher.dispatch) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.processReceipts) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.confirmPayments) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.compensateFailures) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.expireTimedOutPayments) })

	app.Hooks().OnPostShutdown(func(error) error {
		stopVerifier()
		workers.Wait()
		dispatcher.client.CloseIdleConnections()
		invClient.closeIdleConnections()
		return nil
	})

	svc := &checkoutService{
		pool:      r.Pools["customer"],
		saga:      &checkoutSaga{pool: r.Pools["customer"], leaseTTL: leaseTTL},
		inventory: invClient,
		provider:  provider,
	}
	h := &checkoutHandler{svc: svc}

	app.Post("/api/checkout", auth.RequireCustomer(verifier), h.handleCheckout)
	app.Get("/api/orders/:id", auth.RequireCustomer(verifier), h.handleGetOrder)
	return nil
}
