package main

import (
	"context"
	"sync"

	"blinkut/internal/dlq"
	"blinkut/internal/projector"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func main() {
	if dlq.Run("catalog", map[string]dlq.Source{
		"outbox":   dlq.Outbox("catalog"),
		"consumer": dlq.Consumer("catalog", stockConsumerName, "DEAD_LETTER", replayStock),
	}) {
		return
	}
	if projector.Command("catalog", map[string]func(context.Context, projector.Operator) error{
		"rebuild": rebuildStock, "recover": recoverStock,
	}) {
		return
	}
	service.Main("catalog", runCatalog)
}

func runCatalog(ctx context.Context, r *service.Resources) error {
	settings, err := loadCacheSettings()
	if err != nil {
		return err
	}
	cache, err := newCache(r.Redis, r.Pools["customer"], settings)
	if err != nil {
		return err
	}
	if cache.health, err = newStockHealth(r.Pools["background"]); err != nil {
		return err
	}
	// Serve from a known state; run retries a failed first load.
	_ = cache.health.load(ctx)
	stock, err := newStockProjector(r.Config, r.RabbitMQ, cache)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { stock.run(ctx) })
	workers.Go(func() { cache.health.run(ctx) })
	workers.Go(func() { cache.runInvalidations(ctx, r.Pools["background"]) })
	defer func() {
		cancel()
		workers.Wait()
		cache.wait()
	}()
	return service.HTTP(func(app *fiber.App, r *service.Resources) error {
		return registerRoutes(app, r, cache)
	})(ctx, r)
}
