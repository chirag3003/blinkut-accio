package integration

import (
	"bytes"
	"context"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Replicas notice a pause or its end quickly, and heartbeats come often.
var (
	rebuildInventoryEnv = append([]string{"INVENTORY_PRODUCT_PROJECTOR_LEADER_RETRY=200ms",
		"INVENTORY_PRODUCT_PROJECTOR_PING_INTERVAL=100ms"}, healthInventoryEnv...)
	rebuildCatalogEnv = []string{noHealthExpiry, "CATALOG_PROJECTOR_LEADER_RETRY=200ms",
		"CATALOG_PROJECTOR_PING_INTERVAL=100ms", "CATALOG_PROJECTOR_HISTORY_TIMEOUT=1s"}
)

func TestStockRebuildFromTheBaseline(t *testing.T) {
	s := NewStack(t)
	sale := StartSale(t, s, 1, rebuildInventoryEnv...)
	sale.Catalog.Restart(t, rebuildCatalogEnv...)
	gw := sale.Gateways[0].URL
	replica := s.Start(t, "catalog", append(InternalAuthEnv(), rebuildCatalogEnv...)...)
	other := s.Start(t, "gateway", "CATALOG_URL="+replica.URL).URL
	gateways := []string{gw, other}

	milk := EvalSetup(t, gw, "s1", "milk", 8, 2)
	EvalSetup(t, gw, "s1", "idle", 3, 1)
	soldOut := EvalSetup(t, gw, "s1", "sold-out", 1, 1)
	EvalSetup(t, gw, "s2", "milk", 9, 1)
	Reserve(t, gw, soldOut[0].Token, "", reserveBody("s1", "sold-out", 1), 200, "")
	Reserve(t, gw, milk[0].Token, "", reserveBody("s1", "milk", 2), 200, "")
	WaitForAvailability(t, gw, "s1", "sold-out", "OUT_OF_STOCK", 0)
	waitForStockMatch(t, sale.Pool)

	// Damage that later events cannot repair, cached by both replicas.
	pgExec(t, sale.Pool, `
		UPDATE catalog.inventory_projection SET available_qty = 4, version = 999 WHERE store_id = 's1' AND product_id = 'milk';
		UPDATE catalog.inventory_projection SET available_qty = 2 WHERE product_id = 'sold-out';
		DELETE FROM catalog.inventory_projection WHERE product_id = 'idle'`)
	if err := testRedis(t, s).Del(t.Context(), "catalog:stock:s1").Err(); err != nil {
		t.Fatal(err)
	}
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 4)
	WaitForAvailability(t, other, "s1", "sold-out", "LOW_STOCK", 2)

	damaged := projectedStock(t, sale.Pool)
	open := holdSwap(t, sale.Pool, "catalog")
	first := startProjectionCommand(t, s, "catalog", "rebuild")
	waitForHeldSwap(t, sale.Pool)
	for _, gateway := range gateways {
		// availabilityOf also reads the listing, with its products and prices.
		for _, key := range [][2]string{{"s1", "milk"}, {"s1", "sold-out"}, {"s2", "milk"}} {
			waitForState(t, gateway, key[0], key[1], unknown)
		}
	}
	if got := projectedStock(t, sale.Pool); !slices.Equal(got, damaged) {
		t.Fatalf("the projection changed before the swap: %v", got)
	}
	// Stock changes while the rebuild runs. Its event comes after the replay.
	Reserve(t, gw, milk[1].Token, "", reserveBody("s1", "milk", 1), 200, "")
	if out, err := projectionCommand(t, s, "catalog", "rebuild").CombinedOutput(); err == nil || !bytes.Contains(out, []byte("already being rebuilt")) {
		t.Fatalf("a second rebuild: %v\n%s", err, out)
	}

	// The command dies in the middle. The projection stays unhealthy, also for
	// a replica that starts now, and no projector resumes on it.
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	replica.Restart(t)
	Eventually(t, 10*time.Second, func() bool {
		return bytes.Contains(replica.Logs(t), []byte(`"catalog projector paused"`))
	})
	for _, gateway := range gateways {
		waitForState(t, gateway, "s1", "milk", unknown)
	}
	if got := projectedStock(t, sale.Pool); !slices.Equal(got, damaged) {
		t.Fatalf("an interrupted rebuild changed the projection: %v", got)
	}

	// From here on neither replica may show a count from before the rebuild.
	watch := watchStock(t, gateways, "s1", map[string][]string{
		"milk": {unknown, "LOW_STOCK 5"}, "sold-out": {unknown, "OUT_OF_STOCK"}, "idle": {"", unknown, "LOW_STOCK 3"},
	})
	open()
	mustProject(t, s, "catalog", "rebuild")
	for _, gateway := range gateways {
		WaitForAvailability(t, gateway, "s1", "milk", "LOW_STOCK", 5)
		WaitForAvailability(t, gateway, "s1", "idle", "LOW_STOCK", 3)
		WaitForAvailability(t, gateway, "s1", "sold-out", "OUT_OF_STOCK", 0)
		waitForState(t, gateway, "s2", "milk", "IN_STOCK")
	}
	watch()
	waitForStockMatch(t, sale.Pool)

	// The live projector goes on where the rebuild stopped.
	mustRunCommand(t, s, "restock", "-store", "s1", "-product", "sold-out", "-qty", "2")
	WaitForAvailability(t, other, "s1", "sold-out", "LOW_STOCK", 2)

	// A row whose events the stream does not have shows that some are missing.
	pgExec(t, sale.Pool, `INSERT INTO catalog.inventory_projection (store_id, product_id, available_qty, version)
		VALUES ('s2', 'idle', 4, 1)`)
	before := projectedStock(t, sale.Pool)
	out, err := projectionCommand(t, s, "catalog", "rebuild").CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("projection-recover")) {
		t.Fatalf("a rebuild from incomplete history: %v\n%s", err, out)
	}
	if got := projectedStock(t, sale.Pool); !slices.Equal(got, before) {
		t.Fatalf("a refused rebuild changed the projection: %v", got)
	}
	waitForState(t, gw, "s1", "milk", unknown)
	mustProject(t, s, "catalog", "recover", "INVENTORY_URL="+sale.Inventories[0].URL)
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 5)
	waitForStockMatch(t, sale.Pool)
}

// A stream that lost its data is declared again, and starts over at offset 0.
func TestRecoveryAfterTheStreamWasLost(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, rebuildInventoryEnv...)
	sale.Catalog.Restart(t, rebuildCatalogEnv...)
	gw := sale.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 8, 1)
	EvalSetup(t, gw, "s1", "idle", 3, 1)
	waitForState(t, gw, "s1", "milk", "IN_STOCK")
	WaitForAvailability(t, gw, "s1", "idle", "LOW_STOCK", 3)
	sale.Catalog.Stop(t)
	// Far enough that the new stream does not catch up with it.
	pgExec(t, sale.Pool, `UPDATE catalog.consumer_checkpoints SET last_processed_offset = 1000000`)
	WithBroker(t, s, func(ch *amqp.Channel) error {
		_, err := ch.QueueDelete("inventory.stream", false, false, false)
		return err
	})
	Eventually(t, 10*time.Second, func() bool { return streamHasEvents(t, s, "inventory.stream") })
	Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 5), 200, "")

	sale.Catalog.Restart(t)
	Eventually(t, 15*time.Second, func() bool {
		return bytes.Contains(sale.Catalog.Logs(t), []byte(`"catalog stream history lost"`))
	})
	waitForState(t, gw, "s1", "idle", unknown)
	if out, err := projectionCommand(t, s, "catalog", "rebuild").CombinedOutput(); err == nil {
		t.Fatalf("rebuilt from a stream without the baseline:\n%s", out)
	}
	mustProject(t, s, "catalog", "recover", "INVENTORY_URL="+sale.Inventories[0].URL)
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 3)
	WaitForAvailability(t, gw, "s1", "idle", "LOW_STOCK", 3)
	if checkpoint := catalogCheckpoint(t, sale.Pool); checkpoint >= 1000000 {
		t.Fatalf("checkpoint is still %d", checkpoint)
	}
	mustRunCommand(t, s, "restock", "-store", "s1", "-product", "milk", "-qty", "1")
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 4)
}

func streamHasEvents(t *testing.T, s *Stack, stream string) (found bool) {
	t.Helper()
	readFirst(t, s, stream, func(int64) { found = true })
	return found
}

// readFirst calls fn with the offset of a stream's oldest event, if it has one.
func readFirst(t *testing.T, s *Stack, stream string, fn func(offset int64)) {
	t.Helper()
	WithBroker(t, s, func(ch *amqp.Channel) error {
		if err := ch.Qos(1, 0, false); err != nil {
			return err
		}
		deliveries, err := ch.Consume(stream, "", false, false, false, false, amqp.Table{"x-stream-offset": "first"})
		if err != nil {
			return nil // Not declared again yet.
		}
		select {
		case d := <-deliveries:
			if offset, ok := d.Headers["x-stream-offset"].(int64); ok {
				fn(offset)
			}
		case <-time.After(300 * time.Millisecond):
		}
		return nil
	})
}

// projectionCommand runs `<service> projection <action>` as an operator would.
func projectionCommand(t *testing.T, s *Stack, service, action string, env ...string) *exec.Cmd {
	t.Helper()
	prefix := map[string]string{"catalog": "CATALOG", "inventory": "INVENTORY_PRODUCT"}[service]
	cmd := operatorCommand(t, s, service, "projection", action)
	cmd.Env = slices.Concat(cmd.Env, InternalAuthEnv(), []string{"RABBITMQ_URL=" + s.RabbitMQURL,
		prefix + "_PROJECTOR_LEADER_RETRY=200ms", prefix + "_PROJECTOR_HISTORY_TIMEOUT=2s"}, env)
	return cmd
}

func mustProject(t *testing.T, s *Stack, service, action string, env ...string) string {
	t.Helper()
	out, err := projectionCommand(t, s, service, action, env...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s projection %s: %v\n%s", service, action, err, out)
	}
	return string(out)
}

func startProjectionCommand(t *testing.T, s *Stack, service, action string, env ...string) *exec.Cmd {
	t.Helper()
	cmd := projectionCommand(t, s, service, action, env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Logf("%s projection %s: %s", service, action, out.String())
		}
	})
	return cmd
}

const swapGate = 4720

// holdSwap stops a rebuild inside the transaction that replaces the projection.
func holdSwap(t *testing.T, pool *pgxpool.Pool, schema string) (open func()) {
	t.Helper()
	pgExec(t, pool, strings.ReplaceAll(`
		CREATE FUNCTION SCHEMA.test_hold_swap() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN PERFORM pg_advisory_xact_lock_shared(4720); RETURN NEW; END $$;
		CREATE TRIGGER test_hold_swap BEFORE UPDATE ON SCHEMA.projection_states
			FOR EACH ROW WHEN (NEW.status = 'READY') EXECUTE FUNCTION SCHEMA.test_hold_swap()`, "SCHEMA", schema))
	return lockInTx(t, pool, `SELECT pg_advisory_xact_lock(4720)`)
}

func waitForHeldSwap(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	Eventually(t, 20*time.Second, func() bool {
		var waiting bool
		if err := pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE locktype = 'advisory' AND objid = $1 AND NOT granted)`, swapGate).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting
	})
}

func projectedStock(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	return textRows(t, pool, `SELECT concat_ws(' ', store_id, product_id, available_qty, version)
		FROM catalog.inventory_projection ORDER BY 1`)
}

func textRows(t *testing.T, pool *pgxpool.Pool, query string) []string {
	t.Helper()
	var out []string
	if err := pool.QueryRow(t.Context(), `SELECT COALESCE(array_agg(r), '{}') FROM (`+query+`) AS q(r)`).Scan(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// waitForStockMatch waits until Catalog has exactly Inventory's stock.
func waitForStockMatch(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	var want, got []string
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last stock in Inventory %v, in Catalog %v", want, got)
		}
	})
	Eventually(t, 15*time.Second, func() bool {
		want = textRows(t, pool, `SELECT concat_ws(' ', store_id, product_id, available, version)
			FROM inventory.stocks ORDER BY 1`)
		got = projectedStock(t, pool)
		return slices.Equal(want, got)
	})
}

// watchStock polls a store on every gateway until the returned function is
// called, which fails the test if a product ever showed anything not allowed.
func watchStock(t *testing.T, gateways []string, storeID string, allowed map[string][]string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan struct{}, len(gateways))
	for _, gateway := range gateways {
		go func() {
			defer func() { done <- struct{}{} }()
			for ; ctx.Err() == nil; time.Sleep(20 * time.Millisecond) {
				listing, err := storeListing(t, gateway, storeID, "")
				if err != nil {
					continue
				}
				got := make(map[string]string)
				for _, p := range listing.Products {
					got[p.ID] = p.Availability
					if p.RemainingQty != nil {
						got[p.ID] += " " + string(rune('0'+*p.RemainingQty))
					}
				}
				for id, states := range allowed {
					if !slices.Contains(states, got[id]) {
						t.Errorf("%s showed %s as %q", gateway, id, got[id])
						return
					}
				}
			}
		}()
	}
	return func() {
		t.Helper()
		cancel()
		for range gateways {
			<-done
		}
	}
}
