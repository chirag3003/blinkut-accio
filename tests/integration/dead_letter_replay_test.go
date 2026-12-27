package integration

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestReplayOutboxRestoresAggregateOrder(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	const store, product = "replay-store", "replay-product"
	EvalSetup(t, sale.Gateways[0].URL, store, product, 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion(store, product, 1))

	// Inject a dead head followed by a valid, unpublished version.
	tx, err := sale.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	for _, version := range []int{2, 3} {
		if _, err := tx.Exec(t.Context(), copyStockEvent, store, product, version); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(t.Context(), `
		UPDATE inventory.outbox_events
		SET status = 'DEAD_LETTER', attempt_count = 10, last_error = 'broker rejected publication'
		WHERE aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)
		  AND aggregate_version = 2`, store, product); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	id := onlyDeadLetterID(t, s, "inventory", "outbox")
	out := mustRunCommand(t, s, "inventory", "dlq", "replay", "-source", "outbox", "-id", id)
	if !strings.Contains(out, "rescheduled") {
		t.Fatalf("expected reschedule, got %s", out)
	}
	// The result is followed by the row's own correlation and event.
	for _, field := range []string{`"correlation_id":"`, `"event_id":"` + id + `"`} {
		if !strings.Contains(out, field) {
			t.Errorf("replay log has no %s: %s", field, out)
		}
	}
	got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion(store, product, 3)), store, product)
	if !slices.Equal(versions(got), []int64{1, 2, 3}) || got[1].EventID.String() != id {
		t.Fatalf("expected original event in version order, got %v", got)
	}
	out = mustRunCommand(t, s, "inventory", "dlq", "inspect", "-source", "outbox", "-id", id)
	if !strings.Contains(out, "broker rejected publication") {
		t.Fatalf("failure history was lost: %s", out)
	}
}

func onlyDeadLetterID(t *testing.T, s *Stack, service, source string) string {
	t.Helper()
	out := mustRunCommand(t, s, service, "dlq", "list", "-source", source)
	var r struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(out), &r); err != nil || r.ID == "" {
		t.Fatalf("expected one dead-letter row: %v\n%s", err, out)
	}
	return r.ID
}

func TestReplayCatalogIsAtomicAndKeepsNewerStock(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	// Inventory stops and an unreadable letter stays pending below.
	sale.Catalog.Restart(t, noHealthExpiry)
	gw := sale.Gateways[0].URL
	const store, product = "s1", "milk"
	EvalSetup(t, gw, store, product, 5, 1)
	WaitForAvailability(t, gw, store, product, "LOW_STOCK", 5)
	sale.Inventories[0].Stop(t)
	checkpoint := catalogCheckpoint(t, sale.Pool)

	// A valid original payload stands for a letter quarantined before a
	// handler repair. Pause precisely between applying it and committing.
	raw := stockPayload(t, store, product, 3, 2)
	letter := uuid.NewString()
	insertCatalogLetter(t, sale.Pool, letter, 0, raw)
	pgExec(t, sale.Pool, `
		CREATE FUNCTION catalog.hold_replay() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(6147);
			RETURN NEW;
		END $$;
		CREATE TRIGGER hold_replay BEFORE UPDATE ON catalog.dead_letter_events
			FOR EACH ROW EXECUTE FUNCTION catalog.hold_replay()`)
	open := lockInTx(t, sale.Pool, `SELECT pg_advisory_xact_lock(6147)`)
	replay := []string{"dlq", "replay", "-source", "consumer", "-id", letter}
	first := operatorCommand(t, s, "catalog", replay...)
	first.Env = append(first.Env, "DLQ_DB_TIMEOUT=30s")
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if first.ProcessState == nil {
			_ = first.Process.Kill()
			_ = first.Wait()
		}
	})
	Eventually(t, 5*time.Second, func() bool {
		var waiting bool
		if err := sale.Pool.QueryRow(t.Context(), `SELECT EXISTS (
			SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 6147 AND NOT granted
		)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting
	})
	if out := mustRunCommand(t, s, "catalog", replay...); !strings.Contains(out, "not_claimed") {
		t.Fatalf("a second operator claimed the same row: %s", out)
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := first.Wait(); err == nil {
		t.Fatal("the killed replay exited cleanly")
	}
	// Wait for PostgreSQL to notice the lost client before unblocking the
	// gate; a client disconnect need not interrupt a blocked SQL statement.
	pgExec(t, sale.Pool, `SELECT pg_terminate_backend(pid, 5000) FROM pg_locks
		WHERE locktype = 'advisory' AND objid = 6147 AND NOT granted`)
	open()
	wantLetter(t, s, "catalog", "consumer", letter, "DEAD_LETTER", raw, 0)
	WaitForAvailability(t, gw, store, product, "LOW_STOCK", 5)

	mustRunCommand(t, s, "catalog", replay...)
	WaitForAvailability(t, gw, store, product, "LOW_STOCK", 2)
	wantLetter(t, s, "catalog", "consumer", letter, "REPLAYED", raw, 1)

	older, malformed := uuid.NewString(), uuid.NewString()
	oldRaw, badRaw := stockPayload(t, store, product, 2, 4), []byte{0xff, '{'}
	insertCatalogLetter(t, sale.Pool, older, 1, oldRaw)
	insertCatalogLetter(t, sale.Pool, malformed, 2, badRaw)
	bulk := operatorCommand(t, s, "catalog", "dlq", "replay-all", "-source", "consumer")
	bulk.Env = append(bulk.Env, "DLQ_BATCH_SIZE=1")
	if out, err := bulk.CombinedOutput(); err == nil || !strings.Contains(string(out), `"outcome":"rejected"`) {
		t.Fatalf("bulk replay should report the failed validation: %v\n%s", err, out)
	}
	wantLetter(t, s, "catalog", "consumer", older, "REPLAYED", oldRaw, 1)
	wantLetter(t, s, "catalog", "consumer", malformed, "DEAD_LETTER", badRaw, 1)
	WaitForAvailability(t, gw, store, product, "LOW_STOCK", 2)
	if got := catalogCheckpoint(t, sale.Pool); got != checkpoint {
		t.Fatalf("replay moved the live checkpoint from %d to %d", checkpoint, got)
	}
	CheckStock(t, sale.Pool, store, product, 5)
}

func TestReplayCatalogRefreshesCachedListing(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool, redis := testPool(t, s), testRedis(t, s)
	inventory := s.Start(t, "inventory", InternalAuthEnv()...)
	catalog := s.Start(t, "catalog", append(InternalAuthEnv(),
		"CATALOG_CACHE_STOCK_TTL_MIN=1m", "CATALOG_CACHE_STOCK_TTL_MAX=1m")...)
	gw := s.Start(t, "gateway", append(InternalAuthEnv(), "EVAL_ENABLED=true",
		"INVENTORY_URL="+inventory.URL, "CATALOG_URL="+catalog.URL)...).URL
	const product = "milk"
	EvalSetup(t, gw, cacheStore, product, 5, 1)
	WaitForAvailability(t, gw, cacheStore, product, "LOW_STOCK", 5)
	Eventually(t, 5*time.Second, func() bool { return cachedVersion(t, redis, product) == 1 })

	replay := func(offset, version, available int64) {
		t.Helper()
		id := uuid.NewString()
		raw := stockPayload(t, cacheStore, product, version, available)
		insertCatalogLetter(t, pool, id, offset, raw)
		mustRunCommand(t, s, "catalog", "dlq", "replay", "-source", "consumer", "-id", id)
		wantLetter(t, s, "catalog", "consumer", id, "REPLAYED", raw, 1)
		WaitForAvailability(t, gw, cacheStore, product, "LOW_STOCK", available)
	}
	// The original cache entry lives well beyond the listing's deadline.
	replay(0, 2, 3)
	Eventually(t, 5*time.Second, func() bool { return cachedVersion(t, redis, product) == 2 })

	s.KillDependency(t, "redis")
	replay(1, 3, 2)
	s.RestartDependency(t, "redis")
	Eventually(t, 10*time.Second, func() bool { return cachedVersion(t, redis, product) == 3 })
}

func TestReplayInventoryProductUpdatesReservationPrice(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	const store, product = "s1", "milk"
	user := EvalSetup(t, gw, store, product, 5, 1)[0]
	raw := productPayload(t, product, 2, "Milk", 850)
	id := uuid.NewString()
	if _, err := sale.Pool.Exec(t.Context(), `INSERT INTO inventory.dead_letter_events (
		id, consumer_name, stream_name, stream_offset, raw_payload, error_reason
	) VALUES ($1, 'inventory-products', 'catalog.stream', 0, $2, 'old handler rejected the payload')`,
		id, raw); err != nil {
		t.Fatal(err)
	}
	mustRunCommand(t, s, "inventory", "dlq", "replay", "-source", "consumer", "-id", id)
	wantLetter(t, s, "inventory", "consumer", id, "REPLAYED", raw, 1)
	Reserve(t, gw, user.Token, "", reserveAtBody(store, product, 1, 1), http.StatusConflict, "PRICE_CHANGED")
	Reserve(t, gw, user.Token, "", reserveAtBody(store, product, 1, 2), http.StatusOK, "")
}

func insertCatalogLetter(t *testing.T, pool *pgxpool.Pool, id string, offset int64, raw []byte) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), `INSERT INTO catalog.dead_letter_events (
		id, consumer_name, stream_name, stream_offset, raw_payload, error_reason
	) VALUES ($1, 'catalog-stock', 'inventory.stream', $2, $3, 'old handler rejected the payload')`,
		id, offset, raw); err != nil {
		t.Fatal(err)
	}
}

func wantLetter(t *testing.T, s *Stack, service, source, id, status string, raw []byte, retries int) {
	t.Helper()
	out := mustRunCommand(t, s, service, "dlq", "inspect", "-source", source, "-id", id)
	var row struct {
		Status  string `json:"status"`
		Payload string `json:"raw_payload"`
		Retries int    `json:"retry_count"`
	}
	if err := json.Unmarshal([]byte(out), &row); err != nil || row.Status != status ||
		row.Payload != `\x`+hex.EncodeToString(raw) || row.Retries != retries {
		t.Fatalf("want %s with original bytes and %d retries, got %s (%v)", status, retries, out, err)
	}
}
