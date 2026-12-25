package main

import (
	"context"
	"errors"
	"strings"
	"time"

	"blinkut/internal/events"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type stockHeartbeat struct {
	version    int64
	occurredAt time.Time
	data       events.InventoryHeartbeatData
}

// record stores what one committed batch says about health: rows the cache
// refused, whose old entries must not be shown, and heartbeats in stream order.
// The projector calls it after writing the cache, so no replica trusts a beat
// before the entries it covers are written.
func (h *stockHealth) record(ctx context.Context, uncached []stockSnapshot, beats []stockHeartbeat) error {
	if len(uncached) == 0 && len(beats) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.timeout)
	defer cancel()
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		q := catalogdb.New(tx)
		for _, s := range uncached {
			if err := q.RequireStockVersion(ctx, catalogdb.RequireStockVersionParams{
				StoreID: s.key.StoreID, ProductID: s.key.ProductID, RequiredVersion: s.version,
			}); err != nil {
				return err
			}
		}
		for _, beat := range beats {
			if err := h.apply(ctx, q, beat); err != nil {
				return err
			}
		}
		return nil
	})
}

// apply merges one report. An old or replayed beat changes nothing. Only a
// fresh and complete one clears the keys it no longer names.
func (h *stockHealth) apply(ctx context.Context, q *catalogdb.Queries, beat stockHeartbeat) error {
	// An old backlog that names no key cannot be bounded either.
	unbounded := beat.data.Overflow || (len(beat.data.BlockedAggregates) == 0 &&
		beat.data.OldestUnpublishedAgeMS > h.unknownAfter.Milliseconds())
	fresh, err := q.AdvanceStockHeartbeat(ctx, catalogdb.AdvanceStockHeartbeatParams{
		Version:      beat.version,
		OccurredAt:   pgtype.Timestamptz{Time: beat.occurredAt, Valid: true},
		Unbounded:    unbounded,
		FreshSeconds: h.unknownAfter.Seconds(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if fresh && !beat.data.Overflow {
		if err := q.ClearSourceBlocks(ctx); err != nil {
			return err
		}
	}
	for _, b := range beat.data.BlockedAggregates {
		if strings.ContainsRune(b.StoreID, 0) || strings.ContainsRune(b.ProductID, 0) {
			continue
		}
		if err := q.RequireStockVersion(ctx, catalogdb.RequireStockVersionParams{
			StoreID: b.StoreID, ProductID: b.ProductID, RequiredVersion: b.RequiredVersion, SourceBlocked: true,
		}); err != nil {
			return err
		}
	}
	return nil
}
