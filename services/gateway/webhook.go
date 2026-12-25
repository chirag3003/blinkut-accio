package main

import (
	"time"

	"blinkut/internal/config"
	"blinkut/internal/webhook"

	"github.com/gofiber/fiber/v3"
)

func registerWebhook(app *fiber.App, cfg config.Config) error {
	limit, err := config.PositiveInt("WEBHOOK_CONCURRENCY", 100)
	if err != nil {
		return err
	}
	queue, err := config.PositiveInt("WEBHOOK_QUEUE_SIZE", 100)
	if err != nil {
		return err
	}
	wait, err := config.Duration("WEBHOOK_QUEUE_TIMEOUT", 200*time.Millisecond)
	if err != nil {
		return err
	}
	cfg.ProxyMaxConns = limit
	p, err := newProxy(cfg.CheckoutURL, cfg)
	if err != nil {
		return err
	}
	slots, waiting := make(chan struct{}, limit), make(chan struct{}, queue)
	handler, err := webhook.Check(func(c fiber.Ctx, _ webhook.Signature) error {
		if !acquireWebhook(slots, waiting, wait) {
			c.Set("Retry-After", "1")
			return c.Status(429).JSON(fiber.Map{"code": "SERVICE_OVERLOADED"})
		}
		defer func() { <-slots }()
		return p.do(c, webhook.Path)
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

func acquireWebhook(slots, waiting chan struct{}, wait time.Duration) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
	}
	select {
	case waiting <- struct{}{}:
		defer func() { <-waiting }()
	default:
		return false
	}
	select {
	case slots <- struct{}{}:
		return true
	case <-time.After(wait):
		return false
	}
}
