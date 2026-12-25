package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type inventoryService struct {
	pool *pgxpool.Pool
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

func (s *inventoryService) seedEvalStock(ctx context.Context, in seedEvalInput) (res seedEvalResult, err error) {
	err = withTx(ctx, s.pool, func(q *inventorydb.Queries) error {
		res, err = seedEvalStockTx(ctx, q, in)
		return err
	})
	return res, err
}

func seedEvalStockTx(ctx context.Context, q *inventorydb.Queries, in seedEvalInput) (seedEvalResult, error) {
	if err := q.UpsertProductProjection(ctx, inventorydb.UpsertProductProjectionParams{
		ProductID:    in.Product.ID,
		Name:         in.Product.Name,
		Brand:        pgText(in.Product.Brand),
		ImageUrl:     pgText(in.Product.ImageURL),
		Quantity:     in.Product.Quantity,
		Unit:         in.Product.Unit,
		SellingPrice: in.Product.SellingPrice,
		IsActive:     in.Product.IsActive,
		IsFlashSale:  in.Product.IsFlashSale,
		Version:      in.Product.PriceVersion,
	}); err != nil {
		return seedEvalResult{}, err
	}

	corrID := telemetry.CorrelationID(ctx)
	now := time.Now().UTC()

	stockRow, err := q.GetStockForUpdate(ctx, inventorydb.GetStockForUpdateParams{
		StoreID:   in.StoreID,
		ProductID: in.Product.ID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		inserted, insertErr := q.InsertInitialStock(ctx, inventorydb.InsertInitialStockParams{
			StoreID:      in.StoreID,
			ProductID:    in.Product.ID,
			TotalStocked: in.Stock,
		})
		if insertErr == nil {
			if err := insertStockInitializedOutbox(ctx, q, in.StoreID, in.Product.ID, inserted.Version, inserted.Available, corrID, now); err != nil {
				return seedEvalResult{}, err
			}
			return seedEvalResult{
				StoreID:   inserted.StoreID,
				ProductID: inserted.ProductID,
				Available: inserted.Available,
				Version:   inserted.Version,
			}, nil
		}
		if !errors.Is(insertErr, pgx.ErrNoRows) {
			return seedEvalResult{}, insertErr
		}
		// Another transaction inserted concurrently; lock and reset it.
		stockRow, err = q.GetStockForUpdate(ctx, inventorydb.GetStockForUpdateParams{
			StoreID:   in.StoreID,
			ProductID: in.Product.ID,
		})
	}
	if err != nil {
		return seedEvalResult{}, err
	}

	live, err := q.ListLiveReservationsForStockForUpdate(ctx, inventorydb.ListLiveReservationsForStockForUpdateParams{
		StoreID:   in.StoreID,
		ProductID: in.Product.ID,
	})
	if err != nil {
		return seedEvalResult{}, err
	}

	avail := stockRow.Available
	ver := stockRow.Version
	for _, r := range live {
		rows, err := q.ExpireReservation(ctx, r.ID)
		if err != nil {
			return seedEvalResult{}, err
		}
		if rows == 0 {
			continue
		}
		avail += r.Qty
		ver++
		env, err := events.NewReservationExpired(in.StoreID, in.Product.ID, ver, uuid.UUID(r.ID.Bytes), r.Qty, avail, corrID, now)
		if err != nil {
			return seedEvalResult{}, err
		}
		if err := insertInventoryOutbox(ctx, q, env, events.RoutingReservationExpired); err != nil {
			return seedEvalResult{}, err
		}
	}

	ver++
	total := in.Stock + stockRow.Sold
	if err := q.SetResetStock(ctx, inventorydb.SetResetStockParams{
		StoreID:      in.StoreID,
		ProductID:    in.Product.ID,
		TotalStocked: total,
		Available:    in.Stock,
		Version:      ver,
	}); err != nil {
		return seedEvalResult{}, err
	}
	if err := insertStockInitializedOutbox(ctx, q, in.StoreID, in.Product.ID, ver, in.Stock, corrID, now); err != nil {
		return seedEvalResult{}, err
	}
	return seedEvalResult{
		StoreID:   in.StoreID,
		ProductID: in.Product.ID,
		Available: in.Stock,
		Version:   ver,
	}, nil
}

func pgText(s *string) pgtype.Text {
	if s == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *s, Valid: true}
}
