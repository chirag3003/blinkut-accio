package main

import (
	"context"
	"encoding/json"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type catalogService struct {
	pool  *pgxpool.Pool
	cache *cache
}

type productSnapshot struct {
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

// errProductInactive refuses setup: metadata is kept, and no one could reserve.
var errProductInactive = &service.Rejection{Status: 409, Code: "PRODUCT_INACTIVE"}

func (s *catalogService) ensureEvalFixtures(ctx context.Context, storeID, productID string) (productSnapshot, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return productSnapshot{}, err
	}
	defer tx.Rollback(ctx)

	q := catalogdb.New(tx)
	if err := q.EnsureEvaluationStore(ctx, storeID); err != nil {
		return productSnapshot{}, err
	}
	inserted, err := q.EnsureEvaluationProduct(ctx, productID)
	if err != nil {
		return productSnapshot{}, err
	}
	row, err := q.GetProduct(ctx, productID)
	if err != nil {
		return productSnapshot{}, err
	}
	if !row.IsActive {
		return productSnapshot{}, errProductInactive
	}
	snap := productSnapshot{
		ID:           row.ID,
		Name:         row.Name,
		Brand:        textPtr(row.Brand),
		ImageURL:     textPtr(row.ImageUrl),
		Quantity:     row.Quantity,
		Unit:         row.Unit,
		SellingPrice: row.SellingPrice,
		PriceVersion: row.PriceVersion,
		IsActive:     row.IsActive,
		IsFlashSale:  row.IsFlashSale,
	}
	if inserted > 0 {
		env, err := events.NewProductUpdated(snap.ID, snap.PriceVersion, events.ProductUpdatedData{
			Name:         snap.Name,
			Brand:        snap.Brand,
			ImageURL:     snap.ImageURL,
			Quantity:     snap.Quantity,
			Unit:         snap.Unit,
			SellingPrice: snap.SellingPrice,
			IsActive:     snap.IsActive,
			IsFlashSale:  snap.IsFlashSale,
		}, telemetry.CorrelationID(ctx), time.Now())
		if err != nil {
			return productSnapshot{}, err
		}
		payload, err := json.Marshal(env)
		if err != nil {
			return productSnapshot{}, err
		}
		if err := q.InsertOutboxEvent(ctx, catalogdb.InsertOutboxEventParams{
			EventID:          postgres.UUID(env.EventID),
			AggregateType:    env.AggregateType,
			AggregateID:      env.AggregateID,
			AggregateVersion: env.AggregateVersion,
			EventType:        env.EventType,
			RoutingKey:       events.RoutingProductUpdated,
			Payload:          payload,
		}); err != nil {
			return productSnapshot{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return productSnapshot{}, err
	}
	return snap, nil
}

func textPtr(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	s := t.String
	return &s
}
