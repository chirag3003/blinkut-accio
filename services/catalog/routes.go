package main

import (
	"context"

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

func registerRoutes(app *fiber.App, r *service.Resources) error {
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
	outboxAge, err := outbox.NewAgeGauge(r.Pools["background"], "catalog.outbox_events")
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
	stock, err := newStockProjector(r.Config, r.RabbitMQ, cache)
	if err != nil {
		return err
	}
	// Serve from a known state; the workers retry a failed first load.
	_ = cache.health.load(r.Context())
	index.refresh(r.Context(), false)
	r.Go(stock.run)
	r.Go(cache.health.run)
	r.Go(func(ctx context.Context) { cache.runInvalidations(ctx, r.Pools["background"]) })
	r.Go(relay.Run)
	r.Go(outboxAge.Run)
	r.Go(index.run)
	r.OnStop(cache.loading.Wait) // Loads outlive the requests that started them.

	// Either source of catalog data will do (Flow 09 §9.10).
	r.Require(
		service.Probe{Name: "database", Check: r.Pools["customer"].Ping},
		service.Probe{Name: "cached_catalog", Check: cache.holdsProducts},
	)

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
