package main

import (
	"context"
	"log/slog"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/projector"
	"blinkut/internal/rabbitmq"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// stockProjector keeps catalog.inventory_projection up to date from
// inventory.stream. Every replica runs one; the holder of the advisory lock is
// active and the others stand by. The stream loop is shared with Inventory's
// product projector.
type stockProjector struct {
	runner *projector.Runner
	lag    metric.Float64Histogram
	cache  *cache
}

const stockConsumerName = "catalog-stock"

func newStockProjector(cfg config.Config, broker *rabbitmq.Client, cache *cache) (*stockProjector, error) {
	settings, err := projector.LoadSettings("CATALOG")
	if err != nil {
		return nil, err
	}
	leader, err := postgres.NewLeader(cfg.DatabaseURL, "catalog-projector",
		"catalog-projector:"+rabbitmq.InventoryStream, settings.DBTimeout, settings.LeaderRetry)
	if err != nil {
		return nil, err
	}
	meter := otel.Meter("blinkut")
	lag, err := meter.Float64Histogram("catalog.projection.lag", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
	if err != nil {
		return nil, err
	}
	p := &stockProjector{lag: lag, cache: cache}
	p.runner, err = projector.New(projector.Options{
		Name: "catalog", Label: "catalog", Stream: rabbitmq.InventoryStream,
		ConsumerName: stockConsumerName, Checkpoints: "catalog.consumer_checkpoints",
		DeadLetters: "catalog.dead_letter_events", States: "catalog.projection_states", NewBatch: p.newBatch,
		Broker: broker, Leader: leader, Settings: settings,
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// run projects until ctx ends, then commits the batch it has buffered.
func (p *stockProjector) run(ctx context.Context) {
	p.runner.Run(ctx)
}

// newBatch starts a batch of inventory stream deliveries.
func (p *stockProjector) newBatch() projector.Batch {
	batch := newStockBatch()
	batch.projector = p
	return batch
}

// observe writes a committed batch to the cache, then records its health. A
// failed cache write is counted and the rows' versions are required of every
// later read; consumption continues.
func (p *stockProjector) observe(ctx context.Context, b *stockBatch) {
	stores := make(map[string]map[string]stockLevel)
	for _, snapshot := range b.changed {
		p.lag.Record(ctx, max(0, time.Since(snapshot.occurredAt).Seconds()))
		levels := stores[snapshot.key.StoreID]
		if levels == nil {
			levels = make(map[string]stockLevel)
			stores[snapshot.key.StoreID] = levels
		}
		levels[snapshot.key.ProductID] = stockLevel{Available: snapshot.available, Version: snapshot.version}
	}
	written := make(map[string]bool, len(stores))
	for storeID, levels := range stores {
		written[storeID] = p.cache.WriteStock(ctx, storeID, b.generation, levels) == nil
	}
	var uncached []stockSnapshot
	for _, snapshot := range b.changed {
		if written[snapshot.key.StoreID] {
			p.cache.lag.Record(ctx, max(0, time.Since(snapshot.occurredAt).Seconds()))
		} else {
			uncached = append(uncached, snapshot)
		}
	}
	// A lost record is replaced by the next beat.
	if err := p.cache.health.record(ctx, uncached, b.beats); err != nil {
		slog.Error("stock health not recorded", "error", err)
	}
}
