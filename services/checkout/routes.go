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
	"blinkut/internal/webhook"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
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
	var webhooks, checkouts, orders *resilience.Limiter
	for group, limiter := range map[resilience.Group]**resilience.Limiter{
		resilience.Webhooks: &webhooks, resilience.Checkout: &checkouts, resilience.Orders: &orders,
	} {
		if *limiter, err = resilience.NewLimiter(group); err != nil {
			return err
		}
	}
	app.Post(webhook.Path, webhooks.Handler, receive)

	invClient, err := newInventoryClient(r.Config.InventoryURL, r.Config.InternalSecrets["checkout"], r.Config.ProxyTimeout)
	if err != nil {
		return err
	}
	contradictions, err := newContradictionCounter()
	if err != nil {
		return err
	}
	worker, err := newOutcomeWorker(r.Pools["payments"], invClient, leaseTTL, contradictions)
	if err != nil {
		return err
	}
	if worker.metrics, err = newCheckoutMetrics(r.Context()); err != nil {
		return err
	}

	reconcileAfter, err := config.Duration("PAYMENT_RECONCILE_AFTER", 30*time.Second)
	if err != nil {
		return err
	}
	newService := func(pool *pgxpool.Pool) *checkoutService {
		return &checkoutService{
			pool: pool,
			saga: &checkoutSaga{
				pool: pool, leaseTTL: leaseTTL, reconcileAfter: reconcileAfter,
				retryBase: worker.retryBase, retryCap: worker.retryCap,
				metrics: worker.metrics,
			},
			inventory: invClient,
			provider:  provider.on(pool),
		}
	}
	recovery, err := newRecoveryWorker(newService(r.Pools["background"]))
	if err != nil {
		return err
	}
	// Refunds are background work, apart from payments and webhooks.
	background := *worker
	background.pool = r.Pools["background"]
	refunds := &refundWorker{
		outcomeWorker: &background, provider: provider.on(background.pool),
		reconcileAfter: reconcileAfter, reconcileEvery: recovery.reconcileEvery,
	}
	lapsed := background
	if lapsed.interval, err = config.Duration("RESERVATION_RECONCILE_INTERVAL", time.Minute); err != nil {
		return err
	}
	monitor, err := newMonitor(r.Pools["background"])
	if err != nil {
		return err
	}
	relay, err := outbox.New(r.Config.DatabaseURL, r.RabbitMQ, "checkout.outbox_events", rabbitmq.CheckoutExchange)
	if err != nil {
		return err
	}
	outboxAge, err := outbox.NewAgeGauge(r.Pools["background"], "checkout.outbox_events")
	if err != nil {
		return err
	}

	reservations, err := newReservationConsumer(r.Config, r.RabbitMQ, contradictions)
	if err != nil {
		return err
	}

	verifier := r.CustomerVerifier()
	for _, w := range []struct {
		interval time.Duration
		scan     func(context.Context) error
	}{
		{recovery.interval, recovery.recoverSagas},
		{recovery.interval, recovery.findLateCaptures},
		{monitor.interval, monitor.check},
		{dispatcher.interval, dispatcher.dispatch},
		{dispatcher.interval, refunds.provider.settleRefunds},
		{worker.interval, worker.processReceipts},
		{worker.interval, worker.confirmPayments},
		{worker.interval, worker.compensateFailures},
		{worker.interval, refunds.refundPayments},
		{worker.interval, worker.expireTimedOutPayments},
		{lapsed.interval, lapsed.closeLapsedOrders},
	} {
		r.Go(func(ctx context.Context) { scan(ctx, w.interval, w.scan) })
	}
	r.Go(relay.Run)
	r.Go(outboxAge.Run)
	r.Go(reservations.Run)
	r.OnStop(dispatcher.client.CloseIdleConnections)
	r.OnStop(invClient.http.Close)

	h := &checkoutHandler{svc: newService(r.Pools["customer"])}

	app.Post("/api/checkout", auth.RequireCustomer(verifier), checkouts.Handler, h.handleCheckout)
	app.Get("/api/orders/:id", auth.RequireCustomer(verifier), orders.Handler, h.handleGetOrder)

	r.Require(service.Probe{Name: "database", Check: r.Pools["customer"].Ping})
	// The provider, saga workers and consumer are all set up by now, and the
	// server listens only once this returns.
	r.Require(service.Probe{Name: "payment_processing", Check: func(context.Context) error { return nil }})
	return nil
}
