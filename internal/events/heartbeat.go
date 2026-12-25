package events

import (
	"encoding/json"
	"time"
)

const (
	RoutingInventoryHeartbeat = "inventory.heartbeat"
	// HeartbeatAggregate is the aggregate type, and the heartbeat's own
	// ordering and version sequence.
	HeartbeatAggregate = "heartbeat"
	// MaxBlockedAggregates is the most stock keys one heartbeat names.
	MaxBlockedAggregates = 100
)

// BlockedStock is a stock key whose events are stuck. Catalog has caught up
// once it holds RequiredVersion.
type BlockedStock struct {
	StockKey
	RequiredVersion int64 `json:"required_version"`
}

type InventoryHeartbeatData struct {
	OldestUnpublishedAgeMS int64          `json:"oldest_unpublished_age_ms"`
	BlockedAggregates      []BlockedStock `json:"blocked_aggregates"`
	// Overflow means that more keys are blocked than are named.
	Overflow bool `json:"overflow"`
}

func NewInventoryHeartbeat(version int64, data InventoryHeartbeatData, occurredAt time.Time) (Envelope, error) {
	if data.BlockedAggregates == nil {
		data.BlockedAggregates = []BlockedStock{}
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return newEnvelope("InventoryHeartbeat", "inventory", HeartbeatAggregate, json.RawMessage(`"inventory"`),
		version, "", nil, occurredAt, raw), nil
}
