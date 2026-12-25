package main

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/rabbitmq"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type stockSnapshot struct {
	key        events.StockKey
	available  int64
	version    int64
	occurredAt time.Time
}

type stockBatch struct {
	offset  int64
	latest  map[events.StockKey]stockSnapshot
	letters []catalogdb.QuarantineStockDeliveryParams
}

func (b *stockBatch) add(offset int64, body []byte) {
	b.offset = offset
	snapshot, reason := decodeStockSnapshot(body)
	switch {
	case reason != "":
		b.letters = append(b.letters, stockDeadLetter(offset, body, reason))
	case snapshot.version > b.latest[snapshot.key].version:
		b.latest[snapshot.key] = snapshot
	}
}

// decodeStockSnapshot returns a zero snapshot for a valid heartbeat, which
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
	if env.AggregateType == "heartbeat" {
		return stockSnapshot{}, ""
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

func stockDeadLetter(offset int64, body []byte, reason string) catalogdb.QuarantineStockDeliveryParams {
	var metadata struct {
		EventID   string `json:"event_id"`
		EventType string `json:"event_type"`
	}
	// Fields that can still be decoded are useful to the operator; the raw
	// bytes are authoritative even when no metadata can be recovered.
	_ = json.Unmarshal(body, &metadata)
	id, err := uuid.Parse(metadata.EventID)
	return catalogdb.QuarantineStockDeliveryParams{
		ID:           pgtype.UUID{Bytes: uuid.New(), Valid: true},
		ConsumerName: stockConsumerName,
		StreamName:   rabbitmq.InventoryStream,
		StreamOffset: offset,
		EventID:      pgtype.UUID{Bytes: id, Valid: err == nil},
		EventType:    pgtype.Text{String: metadata.EventType, Valid: metadata.EventType != "" && !strings.ContainsRune(metadata.EventType, 0)},
		RawPayload:   append([]byte{}, body...),
		ErrorReason:  reason,
	}
}

// commitStockBatch uses the session that owns the leadership lock. A caller
// may acknowledge the batch only after this transaction commits.
func commitStockBatch(ctx context.Context, conn *pgx.Conn, b stockBatch) ([]stockSnapshot, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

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
			return nil, err
		}
		if rows != 0 {
			changed = append(changed, snapshot)
		}
	}
	for _, letter := range b.letters {
		if err := q.QuarantineStockDelivery(ctx, letter); err != nil {
			return nil, err
		}
	}
	if err := advanceStockCheckpoint(ctx, q, b.offset); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return changed, nil
}
