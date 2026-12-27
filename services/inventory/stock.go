package main

import (
	"context"
	"errors"
	"fmt"

	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
)

// stockLevel is a stock row's state after an update, for that update's event.
type stockLevel struct {
	Available, Version int64
}

// returnStock moves units from reserved back to available.
func returnStock(ctx context.Context, q *inventorydb.Queries, storeID, productID string, qty int64) (stockLevel, error) {
	row, err := q.ReturnStock(ctx, inventorydb.ReturnStockParams{StoreID: storeID, ProductID: productID, Qty: qty})
	if errors.Is(err, pgx.ErrNoRows) {
		return stockLevel{}, fmt.Errorf("%w: return stock missing row", errStockInvariant)
	}
	return stockLevel{Available: row.Available, Version: row.Version}, err
}

// reserveStock moves qty from available to reserved, or returns
// errInsufficientStock and changes nothing.
func reserveStock(ctx context.Context, q *inventorydb.Queries, storeID, productID string, qty int64) (stockLevel, error) {
	row, err := q.ReserveStock(ctx, inventorydb.ReserveStockParams{StoreID: storeID, ProductID: productID, Qty: qty})
	if errors.Is(err, pgx.ErrNoRows) {
		return stockLevel{}, errInsufficientStock
	}
	if err != nil {
		return stockLevel{}, err
	}
	return stockLevel{Available: row.Available, Version: row.Version}, nil
}
