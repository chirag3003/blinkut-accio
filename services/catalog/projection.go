package main

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"blinkut/internal/events"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
)

type stockSnapshot struct {
	key        events.StockKey
	available  int64
	version    int64
	occurredAt time.Time
	// beat is set, and everything else zero, for a heartbeat.
	beat *stockHeartbeat
}

// stockBatch is one flush of inventory stream deliveries: the highest valid
// snapshot per stock row. The shared loop commits it with the quarantined
// deliveries and the checkpoint.
type stockBatch struct {
	projector *stockProjector
	latest    map[events.StockKey]stockSnapshot
	changed   []stockSnapshot
	beats     []stockHeartbeat // In stream order.
	// generation is the projection's at the time of the commit.
	generation int64
}

func newStockBatch() *stockBatch {
	return &stockBatch{latest: make(map[events.StockKey]stockSnapshot)}
}

// Add keeps the highest valid version per stock row, and every heartbeat.
func (b *stockBatch) Add(body []byte) (reason string) {
	snapshot, reason := decodeStockSnapshot(body)
	if reason != "" {
		return reason
	}
	if snapshot.beat != nil {
		b.beats = append(b.beats, *snapshot.beat)
	}
	if snapshot.version > b.latest[snapshot.key].version {
		b.latest[snapshot.key] = snapshot
	}
	return ""
}

// decodeStockSnapshot returns only a beat for a valid heartbeat, which
// advances progress without changing stock.
func decodeStockSnapshot(body []byte) (stockSnapshot, string) {
	var env events.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return stockSnapshot{}, "invalid event envelope"
	}
	if env.SchemaVersion != events.SchemaVersion {
		return stockSnapshot{}, "unsupported schema version"
	}
	if err := events.Validate(body); err != nil {
		return stockSnapshot{}, "event does not match schema"
	}
	if env.Producer != "inventory" {
		return stockSnapshot{}, "unexpected producer for inventory stream"
	}
	if env.AggregateType == events.HeartbeatAggregate {
		beat := &stockHeartbeat{version: env.AggregateVersion}
		var err error
		if beat.occurredAt, err = time.Parse(time.RFC3339Nano, env.OccurredAt); err != nil {
			return stockSnapshot{}, "invalid occurrence timestamp"
		}
		if err := json.Unmarshal(env.Data, &beat.data); err != nil {
			return stockSnapshot{}, "invalid heartbeat"
		}
		return stockSnapshot{beat: beat}, ""
	}
	snapshot := stockSnapshot{version: env.AggregateVersion}
	if err := json.Unmarshal(env.AggregateID, &snapshot.key); err != nil ||
		strings.ContainsRune(snapshot.key.StoreID, 0) || strings.ContainsRune(snapshot.key.ProductID, 0) {
		return stockSnapshot{}, "invalid stock key"
	}
	var data events.StockInitializedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return stockSnapshot{}, "invalid available quantity"
	}
	snapshot.available = data.AvailableQty
	var err error
	snapshot.occurredAt, err = time.Parse(time.RFC3339Nano, env.OccurredAt)
	if err != nil {
		return stockSnapshot{}, "invalid occurrence timestamp"
	}
	return snapshot, ""
}

// Apply upserts the batch's snapshots, strictly newer versions only.
func (b *stockBatch) Apply(ctx context.Context, tx pgx.Tx) error {
	q := catalogdb.New(tx)
	changed := make([]stockSnapshot, 0, len(b.latest))
	for _, snapshot := range b.latest {
		rows, err := q.UpsertStockProjection(ctx, catalogdb.UpsertStockProjectionParams{
			StoreID:      snapshot.key.StoreID,
			ProductID:    snapshot.key.ProductID,
			AvailableQty: snapshot.available,
			Version:      snapshot.version,
		})
		if err != nil {
			return err
		}
		if rows != 0 {
			changed = append(changed, snapshot)
		}
	}
	b.changed = changed
	var err error
	b.generation, err = q.StockGeneration(ctx, stockConsumerName)
	return err
}

func (b *stockBatch) Observe(ctx context.Context) {
	b.projector.observe(ctx, b)
}
