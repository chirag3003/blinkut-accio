package main

import (
	"blinkut/internal/config"
	"blinkut/internal/resilience"
	"blinkut/internal/webhook"

	"github.com/gofiber/fiber/v3"
)

func registerWebhook(app *fiber.App, cfg config.Config) error {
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
	app.Hooks().OnPostShutdown(func(error) error {
		p.client.CloseIdleConnections()
		return nil
	})
	return nil
}
