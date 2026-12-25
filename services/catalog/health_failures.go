// The projector's own quarantined stock events, read from the dead letters so
// that replaying or resolving one needs no other bookkeeping.
package main

import (
	"context"
	"encoding/json"
	"strings"

	"blinkut/internal/events"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5/pgtype"
)

// stockFailure is what a quarantined payload still says about itself.
type stockFailure struct {
	key events.StockKey
	// version is 0 if it cannot be read.
	version int64
	// unnamed failures may concern any key. An unreadable heartbeat concerns
	// none: a missing beat is judged by its age.
	unnamed, heartbeat bool
}

func parseStockFailure(payload []byte) stockFailure {
	var env struct {
		AggregateType    string          `json:"aggregate_type"`
		AggregateID      json.RawMessage `json:"aggregate_id"`
		AggregateVersion json.Number     `json:"aggregate_version"`
	}
	// A field of the wrong type leaves the others readable.
	_ = json.Unmarshal(payload, &env)
	if env.AggregateType == events.HeartbeatAggregate {
		return stockFailure{heartbeat: true}
	}
	var f stockFailure
	if env.AggregateType != "stock" || json.Unmarshal(env.AggregateID, &f.key) != nil ||
		f.key.StoreID == "" || f.key.ProductID == "" ||
		strings.ContainsRune(f.key.StoreID, 0) || strings.ContainsRune(f.key.ProductID, 0) {
		return stockFailure{unnamed: true}
	}
	if version, err := env.AggregateVersion.Int64(); err == nil && version > 0 {
		f.version = version
	}
	return f
}

// addLocalFailures folds the dead letters into v. A pending one degrades once
// it is unknownAfter old, unless the projection has since reached its version.
// A letter that is resolved without reaching it takes another status, such as
// RESOLVED, and is then ignored.
func (h *stockHealth) addLocalFailures(ctx context.Context, q *catalogdb.Queries, v *healthView) error {
	letters, err := q.ListStockDeadLetters(ctx, stockConsumerName)
	if err != nil {
		return err
	}
	var unread []pgtype.UUID
	for _, l := range letters {
		if _, ok := h.letters[l.ID.Bytes]; !ok {
			unread = append(unread, l.ID)
		}
	}
	if len(unread) > 0 {
		payloads, err := q.GetDeadLetterPayloads(ctx, unread)
		if err != nil {
			return err
		}
		for _, p := range payloads {
			h.letters[p.ID.Bytes] = parseStockFailure(p.RawPayload)
		}
	}

	var stores, products []string
	for _, l := range letters {
		if f := h.letters[l.ID.Bytes]; !f.unnamed && !f.heartbeat {
			stores, products = append(stores, f.key.StoreID), append(products, f.key.ProductID)
		}
	}
	reached := make(map[events.StockKey]int64, len(stores))
	if len(stores) > 0 {
		rows, err := q.ListProjectionVersions(ctx, catalogdb.ListProjectionVersionsParams{StoreIds: stores, ProductIds: products})
		if err != nil {
			return err
		}
		for _, r := range rows {
			reached[events.StockKey{StoreID: r.StoreID, ProductID: r.ProductID}] = r.Version
		}
	}

	for _, l := range letters {
		f := h.letters[l.ID.Bytes]
		due := l.Status == "DEAD_LETTER" && l.AgeSeconds >= h.unknownAfter.Seconds()
		switch {
		case f.heartbeat:
		case f.unnamed:
			v.unbounded = v.unbounded || due
		case f.version > 0 && reached[f.key] >= f.version:
			v.require(f.key, keyHealth{floor: f.version})
		case due:
			v.require(f.key, keyHealth{blocked: true})
		}
	}
	return nil
}
