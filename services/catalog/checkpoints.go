package main

import (
	"context"
	"errors"

	"blinkut/internal/rabbitmq"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
)

const stockConsumerName = "catalog-stock"

func loadStockCheckpoint(ctx context.Context, q *catalogdb.Queries) (int64, error) {
	offset, err := q.LoadCheckpoint(ctx, catalogdb.LoadCheckpointParams{
		ConsumerName: stockConsumerName,
		StreamName:   rabbitmq.InventoryStream,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return -1, nil
	}
	return offset, err
}

func advanceStockCheckpoint(ctx context.Context, q *catalogdb.Queries, offset int64) error {
	return q.AdvanceCheckpoint(ctx, catalogdb.AdvanceCheckpointParams{
		ConsumerName:        stockConsumerName,
		StreamName:          rabbitmq.InventoryStream,
		LastProcessedOffset: offset,
	})
}
