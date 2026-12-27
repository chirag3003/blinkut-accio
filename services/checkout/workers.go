package main

import (
	"context"
	"sync"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
)

type outcomeWorker struct {
	pool                                 *pgxpool.Pool
	inventory                            *inventoryClient
	interval, lease, retryBase, retryCap time.Duration
	batch, attempts                      int32
	contradictions                       metric.Int64Counter
	metrics                              *checkoutMetrics
}

func newOutcomeWorker(pool *pgxpool.Pool, inv *inventoryClient, lease time.Duration, contradictions metric.Int64Counter) (*outcomeWorker, error) {
	w := &outcomeWorker{pool: pool, inventory: inv, lease: lease, contradictions: contradictions}
	var err error
	if w.interval, err = config.Duration("PAYMENT_WORKER_INTERVAL", 200*time.Millisecond); err != nil {
		return nil, err
	}
	if w.retryBase, err = config.Duration("PAYMENT_RETRY_BASE", time.Second); err != nil {
		return nil, err
	}
	if w.retryCap, err = config.Duration("PAYMENT_RETRY_CAP", time.Minute); err != nil {
		return nil, err
	}
	batch, err := config.PositiveInt("PAYMENT_WORKER_BATCH", 25)
	if err != nil {
		return nil, err
	}
	attempts, err := config.PositiveInt("WEBHOOK_INBOX_MAX_ATTEMPTS", 8)
	if err != nil {
		return nil, err
	}
	w.batch, w.attempts = int32(batch), int32(attempts)
	return w, nil
}

// jobContext is the context of one durable job: the correlation it was saved
// with and the IDs that its log lines carry.
func jobContext(ctx context.Context, correlationID string, ids ...any) context.Context {
	return telemetry.With(telemetry.WithCorrelationID(ctx, correlationID), ids...)
}

// retryPolicy is the backoff for an outcome that must be tried again.
type retryPolicy struct{ base, cap time.Duration }

func (w *outcomeWorker) retryPolicy() retryPolicy { return retryPolicy{w.retryBase, w.retryCap} }

func scan(ctx context.Context, interval time.Duration, run func(context.Context) error) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := run(ctx); err != nil && ctx.Err() == nil {
				telemetry.Logger(ctx).Error("payment worker scan failed", "error", err)
			}
		}
	}
}

func (w *outcomeWorker) processReceipts(ctx context.Context) error {
	rows, err := checkoutdb.New(w.pool).ClaimReceipts(ctx, checkoutdb.ClaimReceiptsParams{
		Owner: postgres.UUID(uuid.New()), Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	for _, row := range rows {
		job := jobContext(ctx, row.CorrelationID, "event_id", row.EventID, "order_id", row.OrderID,
			"payment_id", row.PaymentID, "payment_attempt_id", row.PaymentAttemptID)
		jobs.Go(func() { w.processReceipt(job, row) })
	}
	jobs.Wait()
	return nil
}

func (w *outcomeWorker) confirmPayments(ctx context.Context) error {
	owner := postgres.UUID(uuid.New())
	rows, err := checkoutdb.New(w.pool).ClaimConfirmations(ctx, checkoutdb.ClaimConfirmationsParams{
		Owner: owner, Ttl: w.lease.Seconds(), BatchSize: w.batch,
	})
	if err != nil || len(rows) == 0 {
		return err
	}
	defer keepLeases(ctx, w.pool, owner, w.lease)()
	var jobs sync.WaitGroup
	for _, row := range rows {
		job := jobContext(ctx, row.CorrelationID.String, "reservation_id", row.ReservationID, "order_id", row.OrderID, "payment_attempt_id", row.PaymentAttemptID)
		jobs.Go(func() { w.confirmPayment(job, row) })
	}
	jobs.Wait()
	return nil
}
