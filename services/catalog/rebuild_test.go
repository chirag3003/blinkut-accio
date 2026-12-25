package main

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"blinkut/internal/events"
)

// A stream that starts at offset 0 can still lack events, for example after it
// was lost and declared again.
func TestReplayFromTheBaselineCountsMissingEvents(t *testing.T) {
	event := func(product string, version int64) []byte {
		env, err := events.NewStockInitialized("s1", product, version, 10-version, "", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	badQuantity := bytes.Replace(event("milk", 2), []byte(`"available_qty":8`), []byte(`"available_qty":-8`), 1)
	milk, bread := events.StockKey{StoreID: "s1", ProductID: "milk"}, events.StockKey{StoreID: "s1", ProductID: "bread"}
	for _, tt := range []struct {
		name      string
		stream    [][]byte
		projected []events.StockKey
		lacking   int64
	}{
		{"complete, with a late duplicate", [][]byte{event("milk", 1), event("milk", 2), event("milk", 1), event("milk", 3)}, []events.StockKey{milk}, 0},
		{"no baseline", [][]byte{event("milk", 3)}, nil, 2},
		{"a hole", [][]byte{event("milk", 1), event("milk", 3)}, nil, 1},
		{"a key without any event", [][]byte{event("milk", 1)}, []events.StockKey{milk, bread}, 1},
		{"a quarantined event that names its version", [][]byte{event("milk", 1), badQuantity, event("milk", 3)}, nil, 0},
		{"a quarantined event that names nothing", [][]byte{event("milk", 1), []byte("{"), event("milk", 3)}, nil, 0},
		{"more holes than quarantined events", [][]byte{event("milk", 1), []byte("{"), event("milk", 4)}, nil, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newStockStaging(true)
			for _, body := range tt.stream {
				s.Add(body)
			}
			if got := s.lacking(tt.projected); got != tt.lacking {
				t.Fatalf("lacking %d events, want %d", got, tt.lacking)
			}
		})
	}
}
