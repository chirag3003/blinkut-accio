package main

import (
	"context"

	"blinkut/internal/projector"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
)

func replayStock(ctx context.Context, tx pgx.Tx, raw []byte) (string, error) {
	batch := newStockBatch()
	rejection, err := projector.ApplyOne(ctx, tx, batch, raw)
	if rejection != "" || err != nil {
		return rejection, err
	}
	// The cache worker sees this only after commit. Queue the refresh with
	// the repaired projection so it also survives a crash or Redis outage.
	q := catalogdb.New(tx)
	for _, snapshot := range batch.changed {
		if err := q.QueueStockRefresh(ctx, snapshot.key.StoreID); err != nil {
			return "", err
		}
	}
	return "", nil
}
