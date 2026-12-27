package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pricingInitialized passes once the product projection, which prices every
// new Reservation, holds its first product.
func pricingInitialized(pool *pgxpool.Pool) func(context.Context) error {
	return func(ctx context.Context) error {
		var initialized bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM inventory.product_projection)`).Scan(&initialized)
		if err == nil && !initialized {
			return errors.New("the pricing projection is empty")
		}
		return err
	}
}

// productSnapshot is the replicated state of one product at one revision.
type productSnapshot struct {
	productID string
	events.ProductUpdatedData
	version    int64
	occurredAt time.Time
}

// productBatch is one flush of catalog stream deliveries: the highest valid
// revision per product. The shared loop commits it with the quarantined
// deliveries and the checkpoint.
type productBatch struct {
	projector *productProjector
	latest    map[string]productSnapshot
	changed   []productSnapshot
}

// Add keeps the highest valid revision per product. A delayed older event
// folds to nothing and still advances progress.
func (b *productBatch) Add(body []byte) (reason string) {
	snapshot, reason := decodeProductSnapshot(body)
	if reason != "" {
		return reason
	}
	if snapshot.version > b.latest[snapshot.productID].version {
		b.latest[snapshot.productID] = snapshot
	}
	return ""
}

func decodeProductSnapshot(body []byte) (productSnapshot, string) {
	var env events.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return productSnapshot{}, "invalid event envelope"
	}
	if env.SchemaVersion != events.SchemaVersion {
		return productSnapshot{}, "unsupported schema version"
	}
	if err := events.Validate(body); err != nil {
		return productSnapshot{}, "event does not match schema"
	}
	if env.Producer != "catalog" {
		return productSnapshot{}, "unexpected producer for catalog stream"
	}
	if env.AggregateType != "product" || env.EventType != "ProductUpdated" {
		return productSnapshot{}, "unsupported catalog event"
	}
	var productID string
	if err := json.Unmarshal(env.AggregateID, &productID); err != nil || productID == "" ||
		strings.ContainsRune(productID, 0) {
		return productSnapshot{}, "invalid product id"
	}
	var data events.ProductUpdatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return productSnapshot{}, "invalid product payload"
	}
	var err error
	snapshot := productSnapshot{productID: productID, ProductUpdatedData: data, version: env.AggregateVersion}
	snapshot.occurredAt, err = time.Parse(time.RFC3339Nano, env.OccurredAt)
	if err != nil {
		return productSnapshot{}, "invalid occurrence timestamp"
	}
	return snapshot, ""
}

// Apply upserts the batch's product states, strictly newer versions only.
func (b *productBatch) Apply(ctx context.Context, tx pgx.Tx) error {
	q := inventorydb.New(tx)
	changed := make([]productSnapshot, 0, len(b.latest))
	for _, snapshot := range b.latest {
		err := q.UpsertProductProjection(ctx, inventorydb.UpsertProductProjectionParams{
			ProductID:    snapshot.productID,
			Name:         snapshot.Name,
			Brand:        postgres.NullableText(snapshot.Brand),
			ImageUrl:     postgres.NullableText(snapshot.ImageURL),
			Quantity:     snapshot.Quantity,
			Unit:         snapshot.Unit,
			SellingPrice: snapshot.SellingPrice,
			IsActive:     snapshot.IsActive,
			IsFlashSale:  snapshot.IsFlashSale,
			Version:      snapshot.version,
		})
		if err != nil {
			return err
		}
		changed = append(changed, snapshot)
	}
	b.changed = changed
	return nil
}

func (b *productBatch) Observe(ctx context.Context) {
	b.projector.observe(ctx, b)
}
