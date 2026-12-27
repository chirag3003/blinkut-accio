package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type inventoryService struct {
	pool    *pgxpool.Pool
	metrics *inventoryMetrics
}

type productProjectionInput struct {
	ID           string  `json:"id"`
	Name         string  `json:"name"`
	Brand        *string `json:"brand"`
	ImageURL     *string `json:"image_url"`
	Quantity     float64 `json:"quantity"`
	Unit         string  `json:"unit"`
	SellingPrice int64   `json:"selling_price"`
	PriceVersion int64   `json:"price_version"`
	IsActive     bool    `json:"is_active"`
	IsFlashSale  bool    `json:"is_flash_sale"`
}

type seedEvalInput struct {
	StoreID string
	Stock   int64
	Product productProjectionInput
}

type seedEvalResult struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Available int64  `json:"available"`
	Version   int64  `json:"version"`
}

// seedAttempts bounds how often setup starts again because a reservation made
// meanwhile was already in use.
const seedAttempts = 20

func (s *inventoryService) seedEvalStock(ctx context.Context, in seedEvalInput) (res seedEvalResult, err error) {
	var expired int
	for range seedAttempts {
		err = withTx(ctx, s.pool, func(q *inventorydb.Queries) error {
			expired = 0
			res, expired, err = seedEvalStockTx(ctx, q, in)
			return err
		})
		if !postgres.IsError(err, postgres.LockNotAvailable) {
			break
		}
	}
	if err != nil {
		s.metrics.recordStockError(ctx, err)
		return res, err
	}
	if expired > 0 {
		s.metrics.expired.Add(ctx, int64(expired))
	}
	return res, nil
}

// seedEvalStockTx ends the live reservations of one stock row and resets it.
// Like every other path it locks reservations before the stock row. A reserve
// in progress needs that row for its debit, so it counts wholly before or
// after setup.
func seedEvalStockTx(ctx context.Context, q *inventorydb.Queries, in seedEvalInput) (seedEvalResult, int, error) {
	if err := q.UpsertProductProjection(ctx, inventorydb.UpsertProductProjectionParams{
		ProductID:    in.Product.ID,
		Name:         in.Product.Name,
		Brand:        postgres.NullableText(in.Product.Brand),
		ImageUrl:     postgres.NullableText(in.Product.ImageURL),
		Quantity:     in.Product.Quantity,
		Unit:         in.Product.Unit,
		SellingPrice: in.Product.SellingPrice,
		IsActive:     in.Product.IsActive,
		IsFlashSale:  in.Product.IsFlashSale,
		Version:      in.Product.PriceVersion,
	}); err != nil {
		return seedEvalResult{}, 0, err
	}

	corrID := telemetry.CorrelationID(ctx)
	now := time.Now().UTC()

	if err := q.LockLiveReservationsOfStock(ctx, inventorydb.LockLiveReservationsOfStockParams{
		StoreID: in.StoreID, ProductID: in.Product.ID,
	}); err != nil {
		return seedEvalResult{}, 0, err
	}
	key := inventorydb.GetStockForUpdateParams{StoreID: in.StoreID, ProductID: in.Product.ID}
	stock, err := q.GetStockForUpdate(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		inserted, insertErr := q.InsertInitialStock(ctx, inventorydb.InsertInitialStockParams{
			StoreID:      in.StoreID,
			ProductID:    in.Product.ID,
			TotalStocked: in.Stock,
		})
		if insertErr == nil {
			return seedEvalResult{
				StoreID:   inserted.StoreID,
				ProductID: inserted.ProductID,
				Available: inserted.Available,
				Version:   inserted.Version,
			}, 0, insertStockInitializedOutbox(ctx, q, in.StoreID, in.Product.ID, inserted.Version, inserted.Available, corrID, now)
		}
		if !errors.Is(insertErr, pgx.ErrNoRows) {
			return seedEvalResult{}, 0, insertErr
		}
		// Another transaction inserted concurrently; lock and reset it.
		stock, err = q.GetStockForUpdate(ctx, key)
	}
	if err != nil {
		return seedEvalResult{}, 0, err
	}

	ended, err := q.ExpireLiveReservationsOfStock(ctx, inventorydb.ExpireLiveReservationsOfStockParams{
		StoreID: in.StoreID, ProductID: in.Product.ID,
	})
	if err != nil {
		return seedEvalResult{}, 0, err
	}
	// One event for each reservation, as if they had expired one by one.
	expired := make([]inventorydb.InsertOutboxEventsParams, len(ended))
	level := stockLevel{Available: stock.Available, Version: stock.Version}
	for i, r := range ended {
		level.Available += r.Qty
		level.Version++
		env, err := events.NewReservationExpired(in.StoreID, in.Product.ID, level.Version, r.ID.Bytes, r.Qty, level.Available, corrID, now)
		if err != nil {
			return seedEvalResult{}, 0, err
		}
		row, err := outboxRow(env, events.RoutingReservationExpired)
		if err != nil {
			return seedEvalResult{}, 0, err
		}
		expired[i] = inventorydb.InsertOutboxEventsParams(row)
	}
	if len(expired) > 0 {
		if _, err := q.InsertOutboxEvents(ctx, expired); err != nil {
			return seedEvalResult{}, 0, err
		}
	}
	version := level.Version + 1
	if err := q.SetResetStock(ctx, inventorydb.SetResetStockParams{
		StoreID:      in.StoreID,
		ProductID:    in.Product.ID,
		TotalStocked: in.Stock + stock.Sold,
		Available:    in.Stock,
		Version:      version,
	}); err != nil {
		return seedEvalResult{}, 0, err
	}
	return seedEvalResult{
		StoreID:   in.StoreID,
		ProductID: in.Product.ID,
		Available: in.Stock,
		Version:   version,
	}, len(ended), insertStockInitializedOutbox(ctx, q, in.StoreID, in.Product.ID, version, in.Stock, corrID, now)
}
