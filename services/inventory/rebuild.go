package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/projector"
	"blinkut/internal/snapshot"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// recoverProducts replaces the product projection as a whole, starting from
// Catalog's current products (Flow 06 §6.12). Reservations go on meanwhile at
// the prices the old projection has, as they do whenever it lags.
func recoverProducts(ctx context.Context, o projector.Operator) error {
	p, err := newProductProjector(o.Config, o.Broker)
	if err != nil {
		return err
	}
	endpoint := cmp.Or(os.Getenv("CATALOG_URL"), "http://127.0.0.1:8083") + "/internal/products/snapshot"
	return p.runner.Rebuild(ctx, o.Pool, projector.Rebuild{Stage: func(ctx context.Context) (projector.Staging, error) {
		stage := &productStaging{productBatch{latest: make(map[string]productSnapshot)}}
		return stage, snapshot.Fetch(ctx, endpoint, "inventory", stage.load)
	}})
}

// productStaging is one batch that holds every product.
type productStaging struct{ productBatch }

func (s *productStaging) load(item json.RawMessage) error {
	var row struct {
		ProductID string `json:"product_id"`
		events.ProductUpdatedData
		Version int64 `json:"version"`
	}
	if err := json.Unmarshal(item, &row); err != nil {
		return err
	}
	if row.ProductID == "" || row.Name == "" || row.Quantity <= 0 || row.SellingPrice < 0 || row.Version < 1 {
		return errors.New("invalid product row")
	}
	s.latest[row.ProductID] = productSnapshot{productID: row.ProductID, ProductUpdatedData: row.ProductUpdatedData, version: row.Version}
	return nil
}

func (s *productStaging) Replace(ctx context.Context, tx pgx.Tx, started time.Time) error {
	q := inventorydb.New(tx)
	if err := q.LockProductProjection(ctx); err != nil {
		return err
	}
	if err := q.ClearProductProjection(ctx, pgtype.Timestamptz{Time: started, Valid: true}); err != nil {
		return err
	}
	return s.Apply(ctx, tx)
}
