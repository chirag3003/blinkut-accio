package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestCatalogProjectorFailover(t *testing.T) {
	s := NewStack(t)
	proxy := NewBrokerProxy(t, s)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	const store = "projector-store"
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	active := s.Start(t, "catalog", append(InternalAuthEnv(), "RABBITMQ_URL="+proxy.URL, noHealthExpiry)...)
	gatewayEnv := append(InternalAuthEnv(), "EVAL_ENABLED=true", "INVENTORY_URL="+inventory.URL)
	gateway := s.Start(t, "gateway", append(gatewayEnv, "CATALOG_URL="+active.URL)...)
	EvalSetup(t, gateway.URL, store, "milk", 5, 1)
	EvalSetup(t, gateway.URL, store, "bread", 5, 1)
	WaitForAvailability(t, gateway.URL, store, "milk", "LOW_STOCK", 5)
	WaitForAvailability(t, gateway.URL, store, "bread", "LOW_STOCK", 5)
	inventory.Kill(t)
	base := catalogCheckpoint(t, pool)

	// The standby has a long buffer timeout so only a full batch can pass the
	// before-commit gate and become visible within the test deadline.
	standby := s.Start(t, "catalog", "CATALOG_PROJECTOR_FLUSH_INTERVAL=1m", noHealthExpiry)
	reader := s.Start(t, "gateway", "CATALOG_URL="+standby.URL)
	gate := holdCatalogCheckpoint(t, pool)
	malformed := []byte{0xff, '{', '\n'}
	v12 := stockPayload(t, store, "milk", 12, 2)
	publishStock(t, s, stockPayload(t, store, "milk", 10, 3), v12,
		stockPayload(t, store, "milk", 11, 4), v12, malformed)
	gate.wait(t)
	if bytes.Contains(standby.Logs(t), []byte(`"catalog projector active"`)) {
		t.Fatal("both replicas took leadership")
	}
	assertCatalogProgress(t, pool, base, 0, nil)
	WaitForAvailability(t, reader.URL, store, "milk", "LOW_STOCK", 5)

	// Kill before commit. Backfill to exactly 100 queued deliveries while the
	// checkpoint lock still prevents the new leader from committing.
	active.Kill(t)
	fill := make([][]byte, 95)
	for i := range fill {
		fill[i] = v12
	}
	publishStock(t, s, fill...)
	Eventually(t, 8*time.Second, func() bool {
		return bytes.Contains(standby.Logs(t), []byte(`"catalog projector active"`))
	})
	gate.wait(t)
	assertCatalogProgress(t, pool, base, 0, nil)
	gate.open(t)
	WaitForAvailability(t, reader.URL, store, "milk", "LOW_STOCK", 2)
	assertCatalogProgress(t, pool, base+100, 1, malformed)

	// Let Catalog commit the isolated event but use the network gate to stop
	// its ACK reaching RabbitMQ. The next leader must start after that offset.
	standby.Stop(t)
	standby.Restart(t, "CATALOG_PROJECTOR_FLUSH_INTERVAL=50ms", "RABBITMQ_URL="+proxy.URL)
	Eventually(t, 6*time.Second, func() bool {
		return bytes.Contains(standby.Logs(t), []byte(`"catalog projector active"`))
	})
	afterCommit := s.Start(t, "catalog", "CATALOG_PROJECTOR_LEADER_RETRY=200ms", noHealthExpiry)
	afterGateway := s.Start(t, "gateway", "CATALOG_URL="+afterCommit.URL)
	gate.close(t)
	adjusted, err := events.NewStockAdjusted(store, "milk", 13, events.StockAdjustedData{
		ReservationID: uuid.New(),
		Reason:        events.QuantityDecreased,
		QuantityDelta: 2,
		AvailableQty:  1,
	}, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	publishStock(t, s, encodeStockEvent(t, adjusted))
	gate.wait(t)
	proxy.Stall()
	t.Cleanup(proxy.Resume)
	gate.open(t)
	WaitForAvailability(t, afterGateway.URL, store, "milk", "LOW_STOCK", 1)
	assertCatalogProgress(t, pool, base+101, 2, malformed)
	standby.Kill(t)
	proxy.Disconnect()

	// Same event ID and lower versions can appear at newer offsets. A
	// sentinel proves both stale deliveries were handled across failover.
	publishStock(t, s, v12, stockPayload(t, store, "milk", 10, 0), stockPayload(t, store, "bread", 2, 3))
	WaitForAvailability(t, afterGateway.URL, store, "bread", "LOW_STOCK", 3)
	WaitForAvailability(t, afterGateway.URL, store, "milk", "LOW_STOCK", 1)
	assertCatalogProgress(t, pool, base+104, 3, malformed)

	// PostgreSQL fails the checkpoint write after both earlier writes of the
	// batch. Consumption must pause at the same offset and retry the batch.
	pgExec(t, pool, `UPDATE catalog.test_projector_gate SET refuse = true`)
	publishStock(t, s, stockPayload(t, store, "milk", 14, 0))
	Eventually(t, 6*time.Second, func() bool {
		return bytes.Contains(afterCommit.Logs(t), []byte(`"catalog projection paused after database failure"`))
	})
	WaitForAvailability(t, afterGateway.URL, store, "milk", "LOW_STOCK", 1)
	assertCatalogProgress(t, pool, base+104, 3, malformed)
	pgExec(t, pool, `UPDATE catalog.test_projector_gate SET refuse = false`)
	WaitForAvailability(t, afterGateway.URL, store, "milk", "OUT_OF_STOCK", 0)
	assertCatalogProgress(t, pool, base+105, 4, malformed)

	// Losing the lock's session in mid-commit rolls the batch back. The
	// projector takes the lock again and rereads from the checkpoint.
	gate.close(t)
	publishStock(t, s, stockPayload(t, store, "milk", 15, 4))
	gate.wait(t)
	pgExec(t, pool, `SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
		WHERE application_name = 'catalog-projector' AND wait_event = 'advisory'`)
	gate.wait(t)
	assertCatalogProgress(t, pool, base+105, 4, malformed)
	gate.open(t)
	WaitForAvailability(t, afterGateway.URL, store, "milk", "LOW_STOCK", 4)
	assertCatalogProgress(t, pool, base+106, 5, malformed)
}

func stockPayload(t *testing.T, store, product string, version, qty int64) []byte {
	t.Helper()
	event, err := events.NewStockInitialized(store, product, version, qty, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return encodeStockEvent(t, event)
}

func encodeStockEvent(t *testing.T, event events.Envelope) []byte {
	t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	ValidateEvent(t, body)
	return body
}

func publishStock(t *testing.T, s *Stack, bodies ...[]byte) {
	t.Helper()
	WithBroker(t, s, func(ch *amqp.Channel) error {
		if err := ch.Confirm(false); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for _, body := range bodies {
			confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, rabbitmq.InventoryExchange, "stock.test", true, false,
				amqp.Publishing{Body: body, DeliveryMode: amqp.Persistent})
			if err != nil {
				return err
			}
			if ack, err := confirm.WaitContext(ctx); err != nil {
				return err
			} else if !ack {
				t.Fatal("broker rejected test stock event")
			}
		}
		return nil
	})
}

type checkpointGate struct {
	conn *pgxpool.Conn
}

func holdCatalogCheckpoint(t *testing.T, pool *pgxpool.Pool) *checkpointGate {
	t.Helper()
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Conn().Close(context.Background())
		conn.Release()
	})
	pgExec(t, pool, `
		CREATE TABLE catalog.test_projector_gate (refuse boolean NOT NULL);
		INSERT INTO catalog.test_projector_gate VALUES (false);
		CREATE FUNCTION catalog.test_hold_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock_shared(4712);
			IF (SELECT refuse FROM catalog.test_projector_gate) THEN
				RAISE EXCEPTION 'checkpoint unavailable' USING ERRCODE = '40001';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER test_hold_checkpoint BEFORE INSERT ON catalog.consumer_checkpoints
			FOR EACH ROW EXECUTE FUNCTION catalog.test_hold_checkpoint();

		CREATE TABLE catalog.test_stock_writes (version bigint NOT NULL);
		CREATE FUNCTION catalog.test_record_stock_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO catalog.test_stock_writes VALUES (NEW.version);
			RETURN NEW;
		END $$;
		CREATE TRIGGER test_record_stock_write AFTER INSERT OR UPDATE ON catalog.inventory_projection
			FOR EACH ROW EXECUTE FUNCTION catalog.test_record_stock_write()`)
	gate := &checkpointGate{conn: conn}
	gate.close(t)
	return gate
}

func (g *checkpointGate) close(t *testing.T) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `SELECT pg_advisory_lock(4712)`); err != nil {
		t.Fatal(err)
	}
}

func (g *checkpointGate) open(t *testing.T) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `SELECT pg_advisory_unlock(4712)`); err != nil {
		t.Fatal(err)
	}
}

func (g *checkpointGate) wait(t *testing.T) {
	t.Helper()
	Eventually(t, 8*time.Second, func() bool {
		var waiting int
		if err := g.conn.QueryRow(t.Context(), `
			SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 4712 AND NOT granted`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 1 {
			t.Fatal("multiple projector transactions reached the checkpoint gate")
		}
		return waiting == 1
	})
}

func catalogCheckpoint(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	var offset int64
	if err := pool.QueryRow(t.Context(), `SELECT last_processed_offset FROM catalog.consumer_checkpoints
		WHERE stream_name = 'inventory.stream'`).Scan(&offset); err != nil {
		t.Fatal(err)
	}
	return offset
}

func assertCatalogProgress(t *testing.T, pool *pgxpool.Pool, offset, stockWrites int64, raw []byte) {
	t.Helper()
	var gotOffset, gotWrites, gotLetters int64
	var gotRaw []byte
	if err := pool.QueryRow(t.Context(), `
		SELECT (SELECT last_processed_offset FROM catalog.consumer_checkpoints WHERE stream_name = 'inventory.stream'),
		       (SELECT count(*) FROM catalog.test_stock_writes),
		       (SELECT count(*) FROM catalog.dead_letter_events),
		       (SELECT raw_payload FROM catalog.dead_letter_events LIMIT 1)`,
	).Scan(&gotOffset, &gotWrites, &gotLetters, &gotRaw); err != nil {
		t.Fatal(err)
	}
	var letters int64
	if raw != nil {
		letters = 1
	}
	if gotOffset != offset || gotWrites != stockWrites || gotLetters != letters || !bytes.Equal(gotRaw, raw) {
		t.Fatalf("want offset %d, stock writes %d, letters %d with raw %q; got %d, %d, %d, %q",
			offset, stockWrites, letters, raw, gotOffset, gotWrites, gotLetters, gotRaw)
	}
}

func pgExec(t *testing.T, pool *pgxpool.Pool, statement string) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
}
