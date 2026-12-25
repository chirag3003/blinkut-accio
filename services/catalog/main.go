package main

import (
	"context"
	"sync"

	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func main() {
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
	projector, err := newStockProjector(r.Config, r.RabbitMQ, cache)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() { projector.run(ctx) })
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
