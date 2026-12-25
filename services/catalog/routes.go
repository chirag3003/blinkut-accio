package main

import (
	"context"
	"sync"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/outbox"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/snapshot"

	"github.com/gofiber/fiber/v3"
)

// productSnapshotRows has what a ProductUpdated event replicates, for every
// product, inactive ones included.
const productSnapshotRows = `SELECT id AS product_id, name, brand, image_url, quantity, unit,
	selling_price, is_active, is_flash_sale, price_version AS version
	FROM catalog.products ORDER BY id`

func registerRoutes(app *fiber.App, r *service.Resources, cache *cache) error {
	threshold, err := config.PositiveInt("LOW_STOCK_THRESHOLD", 5)
	if err != nil {
		return err
	}
	pageSize, err := config.PositiveInt("CATALOG_DEFAULT_PAGE_SIZE", 20)
	if err != nil {
		return err
	}
	maxPageSize, err := config.PositiveInt("CATALOG_MAX_PAGE_SIZE", 100)
	if err != nil {
		return err
	}
	reads, err := resilience.NewLimiter(resilience.Catalog)
	if err != nil {
		return err
	}
	relay, err := outbox.New(r.Config.DatabaseURL, r.RabbitMQ, "catalog.outbox_events", rabbitmq.CatalogExchange)
	if err != nil {
		return err
	}
	index, err := newStoreIndex(r)
	if err != nil {
		return err
	}
	products, err := snapshot.NewServer(r.Pools["background"], "catalog", productSnapshotRows)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(context.Background())
	index.refresh(ctx, false)
	var workers sync.WaitGroup
	workers.Go(func() { relay.Run(ctx) })
	workers.Go(func() { index.run(ctx) })
	app.Hooks().OnPostShutdown(func(error) error {
		stop()
		workers.Wait()
		return nil
	})

	internalAuth := auth.NewInternalAuth(r.Config.InternalSecrets)
	h := &catalogHandler{svc: &catalogService{pool: r.Pools["customer"], cache: cache}}
	app.Post("/internal/eval/setup", internalAuth.Allow("gateway"), h.evalSetup)
	app.Get("/internal/products/snapshot", internalAuth.Allow("inventory"), products.Handle)
	app.Post("/internal/geo/rebuild", internalAuth.Allow("inventory"), func(c fiber.Ctx) error {
		index.requestRecovery()
		return c.SendStatus(fiber.StatusAccepted)
	})
	app.Get("/api/locations", reads.Handler, h.locations(r.Config.ProxyTimeout))
	app.Get("/api/products", reads.Handler, h.nearbyProducts(index, int64(threshold), min(pageSize, maxPageSize), maxPageSize, r.Config.ProxyTimeout))
	app.Get("/api/products/:id", reads.Handler, h.productDetails(index, int64(threshold), r.Config.ProxyTimeout))
	app.Get("/api/stores/:storeId/products", reads.Handler, h.storeProducts(int64(threshold), min(pageSize, maxPageSize), maxPageSize, r.Config.ProxyTimeout))
	app.Get("/api/categories", reads.Handler, h.categories(r.Config.ProxyTimeout))
	return nil
}
