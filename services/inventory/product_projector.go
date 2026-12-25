package main

import (
	"context"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/projector"
	"blinkut/internal/rabbitmq"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// productProjector keeps inventory.product_projection up to date from
// catalog.stream. Every replica runs one; the holder of the advisory lock is
// active and the others stand by. The stream loop is shared with Catalog's
// stock projector.
type productProjector struct {
	runner *projector.Runner
	lag    metric.Float64Histogram
}

const productConsumerName = "inventory-products"

func newProductProjector(cfg config.Config, broker *rabbitmq.Client) (*productProjector, error) {
	settings, err := projector.LoadSettings("INVENTORY_PRODUCT")
	if err != nil {
		return nil, err
	}
	leader, err := postgres.NewLeader(cfg.DatabaseURL, "inventory-product-projector",
		"inventory-product-projector:"+rabbitmq.CatalogStream, settings.DBTimeout, settings.LeaderRetry)
	if err != nil {
		return nil, err
	}
	meter := otel.Meter("blinkut")
	lag, err := meter.Float64Histogram("inventory.product.projection.lag", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
	if err != nil {
		return nil, err
	}
	p := &productProjector{lag: lag}
	p.runner, err = projector.New(projector.Options{
		Name: "inventory.product", Label: "inventory product", Stream: rabbitmq.CatalogStream,
		ConsumerName: productConsumerName, Checkpoints: "inventory.consumer_checkpoints",
		DeadLetters: "inventory.dead_letter_events", States: "inventory.projection_states", NewBatch: p.newBatch,
		Broker: broker, Leader: leader, Settings: settings,
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// run projects until ctx ends, then commits the batch it has buffered.
func (p *productProjector) run(ctx context.Context) {
	p.runner.Run(ctx)
}

// newBatch starts a batch of catalog stream deliveries.
func (p *productProjector) newBatch() projector.Batch {
	return &productBatch{projector: p, latest: make(map[string]productSnapshot)}
}

// observe records a committed batch.
func (p *productProjector) observe(ctx context.Context, b *productBatch) {
	for _, snapshot := range b.changed {
		p.lag.Record(ctx, max(0, time.Since(snapshot.occurredAt).Seconds()))
	}
}
