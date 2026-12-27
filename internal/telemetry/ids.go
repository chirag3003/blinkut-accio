package telemetry

import (
	"encoding/json"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
)

const correlationKeyName = "correlation_id"

// idKeys name the correlation ID and the business IDs that link executions.
var idKeys = []string{correlationKeyName, "reservation_id", "order_id", "payment_id", "payment_attempt_id", "event_id"}

// RecordIDs reads the correlation ID, and the business IDs as log keys and
// values, from stored work or events: JSON objects, looked at together with the
// "payload" and "data" inside them. The first value found for a key wins, and
// only a value shaped like an ID counts.
func RecordIDs(records ...[]byte) (correlationID string, ids []any) {
	found := map[string]string{}
	var read func(map[string]any)
	read = func(object map[string]any) {
		for _, key := range idKeys {
			if v, ok := object[key].(string); ok && found[key] == "" && validID.MatchString(v) {
				found[key] = v
			}
		}
		for _, key := range []string{"payload", "data"} {
			if inner, ok := object[key].(map[string]any); ok {
				read(inner)
			}
		}
	}
	for _, record := range records {
		var object map[string]any
		if json.Unmarshal(record, &object) == nil {
			read(object)
		}
	}
	for _, key := range idKeys[1:] {
		if found[key] != "" {
			ids = append(ids, key, found[key])
		}
	}
	return found[correlationKeyName], ids
}

// Attributes turns log keys and values into redacted span attributes.
func Attributes(args ...any) []attribute.KeyValue {
	var record slog.Record
	record.Add(args...)
	var out []attribute.KeyValue
	record.Attrs(func(a slog.Attr) bool {
		out = append(out, attribute.String(a.Key, Redact(a.Value.String())))
		return true
	})
	return out
}
