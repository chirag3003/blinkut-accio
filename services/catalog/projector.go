package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// stockProjector keeps catalog.inventory_projection up to date from
// inventory.stream. Every replica runs one; the holder of the advisory lock is
// active and the others stand by.
type stockProjector struct {
	broker *rabbitmq.Client
	leader *postgres.Leader

	batchSize, prefetch                int
	flushAfter, leaderRetry, dbTimeout time.Duration
	pingEach, dbRetryMin, dbRetryMax   time.Duration
	lag                                metric.Float64Histogram
	batchSizes                         metric.Int64Histogram
	dbRetries, deadLetters             metric.Int64Counter
	activeProjectors                   metric.Int64UpDownCounter
}

func newStockProjector(cfg config.Config, broker *rabbitmq.Client) (*stockProjector, error) {
	p := &stockProjector{broker: broker}
	var err error
	if p.batchSize, err = config.PositiveInt("CATALOG_PROJECTOR_BATCH_SIZE", 100); err != nil {
		return nil, err
	}
	if p.prefetch, err = config.PositiveInt("CATALOG_PROJECTOR_PREFETCH", 500); err != nil {
		return nil, err
	}
	for key, v := range map[string]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		"CATALOG_PROJECTOR_FLUSH_INTERVAL": {&p.flushAfter, 50 * time.Millisecond},
		"CATALOG_PROJECTOR_LEADER_RETRY":   {&p.leaderRetry, 2 * time.Second},
		"CATALOG_PROJECTOR_DB_TIMEOUT":     {&p.dbTimeout, 5 * time.Second},
		"CATALOG_PROJECTOR_PING_INTERVAL":  {&p.pingEach, time.Second},
		"CATALOG_PROJECTOR_RETRY_MIN":      {&p.dbRetryMin, 100 * time.Millisecond},
		"CATALOG_PROJECTOR_RETRY_MAX":      {&p.dbRetryMax, 5 * time.Second},
	} {
		if *v.dst, err = config.Duration(key, v.fallback); err != nil {
			return nil, err
		}
	}
	p.leader, err = postgres.NewLeader(cfg.DatabaseURL, "catalog-projector",
		"catalog-projector:"+rabbitmq.InventoryStream, p.dbTimeout, p.leaderRetry)
	if err != nil {
		return nil, err
	}

	meter := otel.Meter("blinkut")
	if p.lag, err = meter.Float64Histogram("catalog.projection.lag", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)); err != nil {
		return nil, err
	}
	if p.batchSizes, err = meter.Int64Histogram("catalog.projector.batch.size"); err != nil {
		return nil, err
	}
	if p.dbRetries, err = meter.Int64Counter("catalog.projector.retries"); err != nil {
		return nil, err
	}
	if p.deadLetters, err = meter.Int64Counter("catalog.projector.dead_letters"); err != nil {
		return nil, err
	}
	if p.activeProjectors, err = meter.Int64UpDownCounter("catalog.projector.active"); err != nil {
		return nil, err
	}
	return p, nil
}

// run projects until ctx ends, then commits the batch it has buffered.
func (p *stockProjector) run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := p.leader.Run(ctx, func(db *pgx.Conn) error { return p.lead(ctx, db) }); err != nil && ctx.Err() == nil {
			slog.Error("catalog projector stopped, competing for leadership again", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(p.leaderRetry/2 + rand.N(p.leaderRetry)):
		}
	}
}

// lead consumes until ctx ends or the session holding the lock is lost.
func (p *stockProjector) lead(ctx context.Context, db *pgx.Conn) error {
	slog.Info("catalog projector active")
	p.activeProjectors.Add(ctx, 1)
	defer p.activeProjectors.Add(context.WithoutCancel(ctx), -1)

	leading, stepDown := context.WithCancelCause(ctx)
	defer stepDown(nil)
	p.broker.Run(leading, func(ctx context.Context, broker *amqp.Connection) error {
		return p.consume(ctx, broker, db, stepDown)
	})
	if ctx.Err() != nil {
		return nil
	}
	return context.Cause(leading)
}

// persist commits the batch, retrying a failure for as long as the session
// lasts. Nothing later is processed before this batch is committed.
func (p *stockProjector) persist(ctx context.Context, db *pgx.Conn, b stockBatch) error {
	delay := p.dbRetryMin
	for {
		// A shutdown lets this attempt finish, but starts no further one.
		attempt, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.dbTimeout)
		changed, err := commitStockBatch(attempt, db, b)
		cancel()
		if err == nil {
			p.observe(ctx, b, changed)
			return nil
		}
		slog.Error("catalog projection paused after database failure", "error", err)
		p.dbRetries.Add(ctx, 1)
		if db.IsClosed() {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay/2 + rand.N(delay/2+1)):
		}
		delay = min(delay*2, p.dbRetryMax)
	}
}

// observe records a committed batch.
func (p *stockProjector) observe(ctx context.Context, b stockBatch, changed []stockSnapshot) {
	for _, snapshot := range changed {
		p.lag.Record(ctx, max(0, time.Since(snapshot.occurredAt).Seconds()))
	}
	for _, letter := range b.letters {
		slog.Warn("inventory event quarantined", "dead_letter_id", letter.ID.String(),
			"stream_offset", letter.StreamOffset, "reason", letter.ErrorReason)
	}
	p.deadLetters.Add(ctx, int64(len(b.letters)))
}
