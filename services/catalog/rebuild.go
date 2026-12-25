// Operator commands that replace the stock projection as a whole (Flow 03
// §3.15, Flow 06 §6.12). internal/projector pauses the live projector, reads
// the stream and swaps the result in; this file knows what a stock row is.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/projector"
	"blinkut/internal/snapshot"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
)

// rebuildStock replays the whole stream.
func rebuildStock(ctx context.Context, o projector.Operator) error {
	err := replaceStock(ctx, o, projector.Rebuild{FromBaseline: true, Stage: func(context.Context) (projector.Staging, error) {
		return newStockStaging(true), nil
	}})
	if errors.Is(err, projector.ErrHistory) {
		return fmt.Errorf("%w; use projection-recover, which starts from Inventory's current stock", err)
	}
	return err
}

// recoverStock starts from Inventory's current stock.
func recoverStock(ctx context.Context, o projector.Operator) error {
	endpoint := cmp.Or(os.Getenv("INVENTORY_URL"), "http://127.0.0.1:8081") + "/internal/inventory/snapshot"
	return replaceStock(ctx, o, projector.Rebuild{Stage: func(ctx context.Context) (projector.Staging, error) {
		stage := newStockStaging(false)
		return stage, snapshot.Fetch(ctx, endpoint, "catalog", stage.load)
	}})
}

func replaceStock(ctx context.Context, o projector.Operator, build projector.Rebuild) error {
	p, err := newStockProjector(o.Config, o.Broker, nil)
	if err != nil {
		return err
	}
	return p.runner.Rebuild(ctx, o.Pool, build)
}

type stockStaging struct {
	latest map[events.StockKey]stockSnapshot
	// heartbeat is the newest one replayed.
	heartbeat int64
	// Every version of a stock row has one event, so a replay from the baseline
	// must meet them all. missing counts those it did not, unreadable the
	// quarantined events that may account for them.
	fromBaseline        bool
	seen                map[events.StockKey]int64
	missing, unreadable int64
}

func newStockStaging(fromBaseline bool) *stockStaging {
	return &stockStaging{fromBaseline: fromBaseline,
		latest: make(map[events.StockKey]stockSnapshot), seen: make(map[events.StockKey]int64)}
}

func (s *stockStaging) load(item json.RawMessage) error {
	var row struct {
		events.StockKey
		AvailableQty int64 `json:"available_qty"`
		Version      int64 `json:"version"`
	}
	if err := json.Unmarshal(item, &row); err != nil {
		return err
	}
	if row.StoreID == "" || row.ProductID == "" || row.AvailableQty < 0 || row.Version < 1 {
		return errors.New("invalid stock row")
	}
	s.latest[row.StockKey] = stockSnapshot{key: row.StockKey, available: row.AvailableQty, version: row.Version}
	return nil
}

func (s *stockStaging) Add(body []byte) string {
	snapshot, reason := decodeStockSnapshot(body)
	if reason != "" {
		switch f := parseStockFailure(body); {
		case f.heartbeat:
		case f.unnamed || f.version == 0:
			s.unreadable++
		default:
			s.meet(f.key, f.version)
		}
		return reason
	}
	if snapshot.beat != nil {
		s.heartbeat = max(s.heartbeat, snapshot.beat.version)
		return ""
	}
	s.meet(snapshot.key, snapshot.version)
	if snapshot.version > s.latest[snapshot.key].version {
		s.latest[snapshot.key] = snapshot
	}
	return ""
}

func (s *stockStaging) meet(key events.StockKey, version int64) {
	last := s.seen[key]
	s.missing += max(0, version-last-1)
	s.seen[key] = max(last, version)
}

// lacking counts the events that the stream must have held and that nothing
// read accounts for. A key that Catalog already knows had a first event too.
func (s *stockStaging) lacking(projected []events.StockKey) int64 {
	missing := s.missing
	for _, key := range projected {
		if s.seen[key] == 0 {
			missing++
		}
	}
	return max(0, missing-s.unreadable)
}

func (s *stockStaging) Replace(ctx context.Context, tx pgx.Tx, _ time.Time) error {
	q := catalogdb.New(tx)
	if err := q.LockStockProjection(ctx); err != nil {
		return err
	}
	if s.fromBaseline {
		projected, err := q.ListProjectedStock(ctx)
		if err != nil {
			return err
		}
		keys := make([]events.StockKey, len(projected))
		for i, row := range projected {
			keys[i] = events.StockKey{StoreID: row.StoreID, ProductID: row.ProductID}
		}
		if n := s.lacking(keys); n > 0 {
			return fmt.Errorf("%w: %d stock events were not found", projector.ErrHistory, n)
		}
	}
	if err := q.ClearStockProjection(ctx); err != nil {
		return err
	}
	rows := make([]catalogdb.InsertStockProjectionParams, 0, len(s.latest))
	for key, row := range s.latest {
		rows = append(rows, catalogdb.InsertStockProjectionParams{
			StoreID: key.StoreID, ProductID: key.ProductID, AvailableQty: row.available, Version: row.version,
		})
	}
	if _, err := q.InsertStockProjection(ctx, rows); err != nil {
		return err
	}
	return q.RequireLaterHeartbeat(ctx, catalogdb.RequireLaterHeartbeatParams{
		ConsumerName: stockConsumerName, Seen: s.heartbeat,
	})
}
