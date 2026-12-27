package main

import (
	"context"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/outbox"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/snapshot"

	"github.com/gofiber/fiber/v3"
)

// stockSnapshotRows has every stock row, idle and sold-out ones included.
const stockSnapshotRows = `SELECT store_id, product_id, available AS available_qty, version
	FROM inventory.stocks ORDER BY store_id, product_id`

func registerRoutes(app *fiber.App, r *service.Resources) error {
	reservationTTL, err := config.Duration("RESERVATION_TTL", 5*time.Minute)
	if err != nil {
		return err
	}
	keyTTL, err := config.Duration("IDEMPOTENCY_KEY_TTL", 24*time.Hour)
	if err != nil {
		return err
	}
	keyCleanupInterval, err := config.Duration("IDEMPOTENCY_CLEANUP_INTERVAL", time.Minute)
	if err != nil {
		return err
	}
	paymentDeadline, err := config.Duration("PAYMENT_DEADLINE_TTL", 10*time.Minute)
	if err != nil {
		return err
	}
	metrics, err := newInventoryMetrics()
	if err != nil {
		return err
	}
	stores, err := newStoreFinder(r)
	if err != nil {
		return err
	}
	room, err := newWaitingRoom(r.Redis)
	if err != nil {
		return err
	}
	expiry, err := newSweeper(r.Pools["background"], metrics)
	if err != nil {
		return err
	}
	monitor, err := newStockMonitor(r.Pools["background"], room, metrics)
	if err != nil {
		return err
	}
	relay, err := outbox.New(r.Config.DatabaseURL, r.RabbitMQ, "inventory.outbox_events", rabbitmq.InventoryExchange)
	if err != nil {
		return err
	}
	outboxAge, err := outbox.NewAgeGauge(r.Pools["background"], "inventory.outbox_events")
	if err != nil {
		return err
	}
	beat, err := newHeartbeat(r.Pools["background"])
	if err != nil {
		return err
	}
	products, err := newProductProjector(r.Config, r.RabbitMQ)
	if err != nil {
		return err
	}
	var reservations, cartReads, cartEdits *resilience.Limiter
	for group, limiter := range map[resilience.Group]**resilience.Limiter{
		resilience.Reservations: &reservations, resilience.CartReads: &cartReads, resilience.CartEdits: &cartEdits,
	} {
		if *limiter, err = resilience.NewLimiter(group); err != nil {
			return err
		}
	}
	stocks, err := snapshot.NewServer(r.Pools["background"], "inventory", stockSnapshotRows)
	if err != nil {
		return err
	}
	verifier := r.CustomerVerifier()
	r.Go(func(ctx context.Context) { deleteExpiredKeys(ctx, r.Pools["background"], keyCleanupInterval) })
	r.Go(expiry.run)
	r.Go(monitor.run)
	r.Go(products.run)
	r.Go(relay.Run)
	r.Go(beat.run)
	r.Go(beat.reportBlocked)
	r.Go(outboxAge.Run)
	r.OnStop(stores.client.Close)
	r.OnStop(func() { _ = room.close() })

	r.Require(service.Probe{Name: "database", Check: r.Pools["customer"].Ping})
	r.Require(service.Probe{Name: "pricing_projection", Check: pricingInitialized(r.Pools["customer"])})
	r.Report(service.Probe{Name: "redis", Check: func(ctx context.Context) error { return r.Redis.Ping(ctx).Err() }})

	internalAuth := auth.NewInternalAuth(r.Config.InternalSecrets)
	h := &inventoryHandler{svc: &inventoryService{pool: r.Pools["customer"], metrics: metrics}}
	app.Post("/internal/eval/seed", internalAuth.Allow("gateway"), h.evalSeed)
	app.Get("/internal/inventory/snapshot", internalAuth.Allow("catalog"), stocks.Handle)

	handoff := &handoffHandler{pool: r.Pools["critical"], paymentDeadline: paymentDeadline, metrics: metrics}
	app.Post("/internal/reservations/:id/bind", internalAuth.Allow("checkout"), handoff.bind)
	app.Post("/internal/reservations/:id/confirm", internalAuth.Allow("checkout"), handoff.confirm)
	app.Post("/internal/reservations/:id/fail", internalAuth.Allow("checkout"), handoff.fail)
	app.Post("/internal/reservations/:id/expire", internalAuth.Allow("checkout"), handoff.expire)

	reserve := &reserver{pool: r.Pools["customer"], stores: stores, room: room, ttl: reservationTTL, keyTTL: keyTTL, metrics: metrics}
	app.Post("/api/cart/reserve", auth.RequireCustomer(verifier), reservations.Handler, reserve.handle)
	// A cancel is a Reservation Release, so it keeps the critical pool.
	cart := &cartHandler{pool: r.Pools["customer"], critical: r.Pools["critical"], stores: stores, metrics: metrics}
	app.Get("/api/cart", auth.RequireCustomer(verifier), cartReads.Handler, cart.read)
	app.Post("/api/cart/revalidate", auth.RequireCustomer(verifier), reservations.Handler, cart.revalidate)
	app.Patch("/api/cart/reservations/:id", auth.RequireCustomer(verifier), cartEdits.Handler, cart.changeQuantity)
	app.Delete("/api/cart/reservations/:id", auth.RequireCustomer(verifier), cartEdits.Handler, cart.cancel)
	return nil
}
