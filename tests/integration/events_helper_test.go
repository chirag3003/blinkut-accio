package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/rabbitmq"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// ReadStream returns the events of a stream from its first retained one up to
// the first that satisfies done, duplicates included. Every event is checked
// against docs/events.schema.json.
func ReadStream(t *testing.T, s *Stack, stream string, within time.Duration, done func(events.Envelope) bool) []events.Envelope {
	t.Helper()
	deadline := time.Now().Add(within)
	var out []events.Envelope
	for time.Now().Before(deadline) {
		var found bool
		if out, found = readStream(t, s, stream, deadline, done); found {
			return out
		}
		time.Sleep(50 * time.Millisecond) // No broker or no stream yet.
	}
	t.Fatalf("%s: wanted event did not arrive within %s; read %d events", stream, within, len(out))
	return nil
}

func readStream(t *testing.T, s *Stack, stream string, deadline time.Time, done func(events.Envelope) bool) (out []events.Envelope, found bool) {
	t.Helper()
	conn, err := rabbitmq.Open(s.RabbitMQURL, time.Second)
	if err != nil {
		return nil, false
	}
	defer func() { conn.CloseDeadline(time.Now().Add(time.Second)) }()
	ch, err := conn.Channel()
	if err != nil {
		return nil, false
	}
	if err := ch.Qos(100, 0, false); err != nil {
		return nil, false
	}
	deliveries, err := ch.Consume(stream, "", false, false, false, false, amqp.Table{"x-stream-offset": "first"})
	if err != nil {
		return nil, false
	}
	timeout := time.After(time.Until(deadline))
	for {
		select {
		case d, ok := <-deliveries:
			if !ok {
				return out, false
			}
			ValidateEvent(t, d.Body)
			var env events.Envelope
			if err := json.Unmarshal(d.Body, &env); err != nil {
				t.Fatal(err)
			}
			if d.DeliveryMode != amqp.Persistent || d.MessageId != env.EventID.String() ||
				d.Type != env.EventType || (d.CorrelationId != env.CorrelationID && len(env.CorrelationID) <= 255) {
				t.Fatalf("message properties disagree with the envelope: %+v", d)
			}
			out = append(out, env)
			if done(env) {
				return out, true
			}
			if err := d.Ack(false); err != nil {
				return out, false
			}
		case <-timeout:
			return out, false
		}
	}
}

func isStock(env events.Envelope, storeID, productID string) bool {
	var key events.StockKey
	return env.AggregateType == "stock" && json.Unmarshal(env.AggregateID, &key) == nil &&
		key == events.StockKey{StoreID: storeID, ProductID: productID}
}

// StockVersion matches one version of one stock row, for ReadStream.
func StockVersion(storeID, productID string, version int64) func(events.Envelope) bool {
	return func(env events.Envelope) bool {
		return env.AggregateVersion == version && isStock(env, storeID, productID)
	}
}

// ProductVersion matches one revision of one product, for ReadStream.
func ProductVersion(productID string, version int64) func(events.Envelope) bool {
	return func(env events.Envelope) bool {
		var id string
		return env.AggregateVersion == version && env.AggregateType == "product" &&
			json.Unmarshal(env.AggregateID, &id) == nil && id == productID
	}
}

// OfProduct keeps the events of one product.
func OfProduct(all []events.Envelope, productID string) []events.Envelope {
	var out []events.Envelope
	for _, env := range all {
		var id string
		if env.AggregateType == "product" && json.Unmarshal(env.AggregateID, &id) == nil && id == productID {
			out = append(out, env)
		}
	}
	return out
}

// OfStock keeps the events of one stock row.
func OfStock(all []events.Envelope, storeID, productID string) []events.Envelope {
	var out []events.Envelope
	for _, env := range all {
		if isStock(env, storeID, productID) {
			out = append(out, env)
		}
	}
	return out
}

// WithBroker runs fn on a channel of its own. The test fails if fn does.
func WithBroker(t *testing.T, s *Stack, fn func(*amqp.Channel) error) {
	t.Helper()
	conn, err := rabbitmq.Open(s.RabbitMQURL, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { conn.CloseDeadline(time.Now().Add(time.Second)) }()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := fn(ch); err != nil {
		t.Fatal(err)
	}
}

// RelayActive reports whether this run of the process became the active relay.
func RelayActive(t *testing.T, p *Process) bool {
	t.Helper()
	return bytes.Contains(p.Logs(t), []byte(`"outbox relay active"`))
}

type OutboxRow struct {
	Status, LastError string
	Attempts          int
}

// StockOutboxRow is what an operator sees for one event of the inventory outbox.
func StockOutboxRow(t *testing.T, pool *pgxpool.Pool, storeID, productID string, version int64) OutboxRow {
	t.Helper()
	var r OutboxRow
	if err := pool.QueryRow(t.Context(), `
		SELECT status, COALESCE(last_error, ''), attempt_count FROM inventory.outbox_events
		WHERE aggregate_type = 'stock' AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)
		  AND aggregate_version = $3`, storeID, productID, version).Scan(&r.Status, &r.LastError, &r.Attempts); err != nil {
		t.Fatal(err)
	}
	return r
}

// OutboxGate stops relays inside the statement that records one status.
type OutboxGate struct{ conn *pgxpool.Conn }

// HoldOutbox closes the gate for updates of the inventory outbox to status.
func HoldOutbox(t *testing.T, pool *pgxpool.Pool, status string) *OutboxGate {
	t.Helper()
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Closing the session also opens the gate, for a test that fails early.
	t.Cleanup(func() {
		conn.Conn().Close(context.Background())
		conn.Release()
	})
	if _, err := conn.Exec(t.Context(), `
		CREATE FUNCTION inventory.hold_outbox() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN PERFORM pg_advisory_xact_lock_shared(4711); RETURN NEW; END $$;
		CREATE TRIGGER hold_outbox BEFORE UPDATE ON inventory.outbox_events
			FOR EACH ROW WHEN (NEW.status = '`+status+`') EXECUTE FUNCTION inventory.hold_outbox();
		SELECT pg_advisory_lock(4711)`); err != nil {
		t.Fatal(err)
	}
	return &OutboxGate{conn}
}

// Waiting counts the relays held at the gate.
func (g *OutboxGate) Waiting(t *testing.T) (n int) {
	t.Helper()
	if err := g.conn.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND objid = 4711 AND NOT granted`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (g *OutboxGate) Open(t *testing.T) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `SELECT pg_advisory_unlock(4711)`); err != nil {
		t.Fatal(err)
	}
}
