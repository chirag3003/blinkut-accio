package main

import (
	"context"
	"sync"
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

	reservations, err := newReservationConsumer(r.Config, r.RabbitMQ, contradictions)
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
	workers.Go(func() { scan(vCtx, recovery.interval, recovery.recoverSagas) })
	workers.Go(func() { scan(vCtx, recovery.interval, recovery.findLateCaptures) })
	workers.Go(func() { scan(vCtx, monitor.interval, monitor.check) })
	workers.Go(func() { scan(vCtx, dispatcher.interval, dispatcher.dispatch) })
	workers.Go(func() { scan(vCtx, dispatcher.interval, refunds.provider.settleRefunds) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.processReceipts) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.confirmPayments) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.compensateFailures) })
	workers.Go(func() { scan(vCtx, worker.interval, refunds.refundPayments) })
	workers.Go(func() { scan(vCtx, worker.interval, worker.expireTimedOutPayments) })
	workers.Go(func() { scan(vCtx, lapsed.interval, lapsed.closeLapsedOrders) })
	workers.Go(func() { relay.Run(vCtx) })
	workers.Go(func() { reservations.Run(vCtx) })

	app.Hooks().OnPostShutdown(func(error) error {
		stopVerifier()
		workers.Wait()
		dispatcher.client.CloseIdleConnections()
		invClient.closeIdleConnections()
		return nil
	})

	h := &checkoutHandler{svc: newService(r.Pools["customer"])}

	app.Post("/api/checkout", auth.RequireCustomer(verifier), checkouts.Handler, h.handleCheckout)
	app.Get("/api/orders/:id", auth.RequireCustomer(verifier), orders.Handler, h.handleGetOrder)
	return nil
}
