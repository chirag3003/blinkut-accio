package main

import (
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/webhook"

	"github.com/gofiber/fiber/v3"
)

func registerWebhook(app *fiber.App, r *service.Resources) error {
	cfg := r.Config
	limiter, err := resilience.NewLimiter(resilience.Webhooks)
	if err != nil {
		return err
	}
	// Webhooks have their own connections to Checkout, one per place.
	cfg.ProxyMaxConns = limiter.InFlight()
	p, err := newProxy(cfg.CheckoutURL, cfg)
	if err != nil {
		return err
	}
	breaker, err := resilience.NewBreaker(resilience.GatewayWebhooks)
	if err != nil {
		return err
	}
	p = p.via(breaker)
	handler, err := webhook.Check(func(c fiber.Ctx, _ webhook.Signature) error {
		return limiter.Run(c, func() error { return p.do(c, webhook.Path) })
	})
	if err != nil {
		return err
	}
	app.Post(webhook.Path, handler)
	r.OnStop(p.client.CloseIdleConnections)
	return nil
}
