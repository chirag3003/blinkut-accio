package main

import (
	"context"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// monitor reports work that is not finishing by itself. It changes nothing:
// stuck sagas are still retried, and dead letters wait for an operator.
type monitor struct {
	pool              *pgxpool.Pool
	interval, overdue time.Duration
	retries           int
	gauge             metric.Int64Gauge
	lastReceipts      int64
	lastDeliveries    int64
}

func newMonitor(pool *pgxpool.Pool) (*monitor, error) {
	m := &monitor{pool: pool}
	var err error
	if m.interval, err = config.Duration("STUCK_CHECK_INTERVAL", 30*time.Second); err != nil {
		return nil, err
	}
	if m.overdue, err = config.Duration("SAGA_STUCK_AFTER", 2*time.Minute); err != nil {
		return nil, err
	}
	if m.retries, err = config.PositiveInt("SAGA_STUCK_RETRIES", 5); err != nil {
		return nil, err
	}
	m.gauge, err = otel.Meter("blinkut").Int64Gauge("checkout.stuck_work",
		metric.WithDescription("Sagas that keep failing or are overdue, and dead letters"))
	return m, err
}

func (m *monitor) check(ctx context.Context) error {
	q := checkoutdb.New(m.pool)
	sagas, err := q.ListStuckSagas(ctx, checkoutdb.ListStuckSagasParams{Retries: int32(m.retries), Overdue: m.overdue.Seconds()})
	if err != nil {
		return err
	}
	dead, err := q.CountDeadLetters(ctx)
	if err != nil {
		return err
	}
	var stuck int64
	for _, s := range sagas { // The oldest few; total counts all of them.
		stuck = s.Total
		telemetry.Logger(telemetry.WithCorrelationID(ctx, s.CorrelationID.String)).Error("checkout saga stuck",
			"order_id", uuid.UUID(s.OrderID.Bytes), "payment_attempt_id", uuid.UUID(s.PaymentAttemptID.Bytes),
			"step", s.CurrentStep, "retries", s.RetryCount, "reason", s.LastError.String, "total", s.Total)
	}
	if dead.Receipts != m.lastReceipts || dead.Deliveries != m.lastDeliveries {
		telemetry.Logger(ctx).Warn("checkout dead letters changed", "webhook_receipts", dead.Receipts, "provider_deliveries", dead.Deliveries)
		m.lastReceipts, m.lastDeliveries = dead.Receipts, dead.Deliveries
	}
	for kind, n := range map[string]int64{"saga": stuck, "webhook_receipt": dead.Receipts, "provider_delivery": dead.Deliveries} {
		m.gauge.Record(ctx, n, metric.WithAttributes(attribute.String("kind", kind)))
	}
	return nil
}
