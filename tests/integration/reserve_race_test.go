package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// reserveAll sends n requests from a bounded number of clients and returns
// their results in order.
func reserveAll(t *testing.T, n, clients int, send func(ctx context.Context, i int) (ReserveResult, error)) []ReserveResult {
	t.Helper()
	results := make([]ReserveResult, n)
	next := make(chan int)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			for i := range next {
				res, err := send(t.Context(), i)
				if err != nil {
					t.Errorf("request %d: %v", i, err)
				}
				results[i] = res
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	return results
}

// waitForBlocked waits until n sessions are blocked on a lock while running the
// named sqlc query.
func waitForBlocked(t *testing.T, pool *pgxpool.Pool, query string, n int) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		var got int
		err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '-- name: ' || $1 || ' %'`, query).Scan(&got)
		return err == nil && got == n
	})
}

// Not parallel: 10,000-request concurrency stress test saturates CPU and sockets.
func TestReserveRaces(t *testing.T) {
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 2)
	gateway := func(i int) string { return sale.Gateways[i%2].URL }
	gw := gateway(0)

	t.Run("10,000 Customers compete for 100 units", func(t *testing.T) {
		var users []EvalUser
		for range 5 {
			users = append(users, EvalSetup(t, gw, "hot", "milk", 100, 2000)...)
		}
		results := reserveAll(t, len(users), 200, func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, gateway(i), users[i].Token, "", reserveBody("hot", "milk", 1))
		})
		ids := map[string]bool{}
		for i, res := range results {
			switch {
			case res.Status == 200:
				ids[res.ReservationID] = true
			case res.Status != 409 || res.Code != "INSUFFICIENT_STOCK":
				t.Fatalf("request %d: %d %s", i, res.Status, res.Body)
			}
		}
		stock := CheckStock(t, sale.Pool, "hot", "milk", 100)
		if len(ids) != 100 || stock.Reserved != 100 || stock.Available != 0 || stock.Total != 100 {
			t.Fatalf("%d Customers were promised units: %+v", len(ids), stock)
		}
		evs := StockEvents(t, sale.Pool, "hot", "milk")
		if got := evs[len(evs)-1].AggregateVersion; got != stock.Version || int64(len(evs)) != stock.Version {
			t.Fatalf("want one event for each of %d versions, got %d ending at %d", stock.Version, len(evs), got)
		}
	})

	t.Run("one Customer repeats a request concurrently", func(t *testing.T) {
		for _, key := range []string{"", "same-key"} {
			product := "double" + key
			user := EvalSetup(t, gw, "s1", product, 1, 1)[0]
			results := reserveAll(t, 40, 40, func(ctx context.Context, i int) (ReserveResult, error) {
				return TryReserve(ctx, gateway(i), user.Token, key, reserveBody("s1", product, 1))
			})
			for _, res := range results {
				if res.Status != 200 || res.Body != results[0].Body {
					t.Fatalf("want %s, got %d %s", results[0].Body, res.Status, res.Body)
				}
			}
			if stock := CheckStock(t, sale.Pool, "s1", product, 1); stock.Reserved != 1 || stock.Version != 2 {
				t.Fatalf("unexpected stock: %+v", stock)
			}
		}
	})

	t.Run("one Customer reserves at two stores concurrently", func(t *testing.T) {
		stores := []string{"s1", "s2"}
		for _, store := range stores {
			EvalSetup(t, gw, store, "either", 10, 1)
		}
		user := EvalSetup(t, gw, "s1", "either", 10, 1)[0]
		results := reserveAll(t, 40, 40, func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, gateway(i), user.Token, "", reserveBody(stores[i/2%2], "either", 1))
		})
		for _, res := range results {
			if res.Status != 200 && res.Code != "RESERVATION_CONFLICT" {
				t.Fatalf("unexpected response: %d %s", res.Status, res.Body)
			}
		}
		held := CheckStock(t, sale.Pool, "s1", "either", 10).Reserved + CheckStock(t, sale.Pool, "s2", "either", 10).Reserved
		if held != 1 {
			t.Fatalf("want one live hold across stores, got %d", held)
		}
	})

	t.Run("setup repeated during reserves does not deadlock or lose units", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "reset", 50, 400)
		done := make(chan struct{})
		go func() {
			defer close(done)
			reserveAll(t, len(users), 40, func(ctx context.Context, i int) (ReserveResult, error) {
				res, err := TryReserve(ctx, gateway(i), users[i].Token, "", reserveBody("s1", "reset", 1))
				if err == nil && res.Status != 200 && res.Code != "INSUFFICIENT_STOCK" {
					err = fmt.Errorf("%d %s", res.Status, res.Body)
				}
				return res, err
			})
		}()
		for range 10 {
			EvalSetup(t, gw, "s1", "reset", 50, 1)
		}
		<-done
		CheckStock(t, sale.Pool, "s1", "reset", 50)
	})

	t.Run("a reserve waiting behind setup uses the new price", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "repriced", 5, 3)
		held := Reserve(t, gw, users[2].Token, "", reserveBody("s1", "repriced", 1), 200, "")
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE catalog.products SET selling_price = 7000, price_version = 2 WHERE id = 'repriced'`); err != nil {
			t.Fatal(err)
		}
		tx, err := sale.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		// Setup must already own the stock row when the reserves arrive. Waiters
		// for a stock row are not served in order, so it cannot just queue first.
		// It expires live holds after taking the row, so block it on one.
		if _, err := tx.Exec(t.Context(), `SELECT 1 FROM inventory.reservations WHERE id = $1 FOR UPDATE`, held.ReservationID); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			resp, err := http.Post(gw+"/api/eval/setup", "application/json", strings.NewReader(`{"store_id":"s1","product_id":"repriced","stock":8,"users":1}`))
			if err != nil {
				t.Errorf("setup: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Errorf("setup: %s", resp.Status)
			}
		})
		waitForBlocked(t, sale.Pool, "ListLiveReservationsForStockForUpdate", 1)
		// Both reserves can only see the old price until setup commits.
		bodies := []string{
			reserveBody("s1", "repriced", 1),
			`{"store_id":"s1","product_id":"repriced","qty":1,"price_version":1}`,
		}
		results := make([]ReserveResult, len(bodies))
		for i, body := range bodies {
			wg.Go(func() {
				var err error
				if results[i], err = TryReserve(t.Context(), gw, users[i].Token, "", body); err != nil {
					t.Errorf("reserve: %v", err)
				}
			})
		}
		waitForBlocked(t, sale.Pool, "ReserveStock", 2)
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		if results[0].Status != 200 || results[1].Code != "PRICE_CHANGED" {
			t.Fatalf("want 200 and PRICE_CHANGED, got %s and %s", results[0].Body, results[1].Body)
		}
		var price, version int64
		if err := sale.Pool.QueryRow(t.Context(), `SELECT unit_price, price_version FROM inventory.reservations WHERE id = $1`,
			results[0].ReservationID).Scan(&price, &version); err != nil {
			t.Fatal(err)
		}
		if price != 7000 || version != 2 {
			t.Fatalf("held new stock at an old price: %d (version %d)", price, version)
		}
		if stock := CheckStock(t, sale.Pool, "s1", "repriced", 8); stock.Reserved != 1 || stock.Available != 7 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})

	t.Run("a deadlock retries the whole transaction", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "deadlock", 5, 1)[0]
		begin := func(sql string, args ...any) pgx.Tx {
			t.Helper()
			tx, err := sale.Pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { tx.Rollback(context.Background()) })
			if _, err := tx.Exec(t.Context(), sql, args...); err != nil {
				t.Fatal(err)
			}
			return tx
		}
		rival := begin(`SELECT 1 FROM inventory.stocks WHERE store_id = 's1' AND product_id = 'deadlock' FOR NO KEY UPDATE`)
		// Never give up first, so PostgreSQL aborts Inventory's transaction.
		if _, err := rival.Exec(t.Context(), `SET LOCAL deadlock_timeout = '1min'`); err != nil {
			t.Fatal(err)
		}
		// Holds the Customer's slot, pausing Inventory after its key lock.
		pause := begin(`INSERT INTO inventory.reservations
			(id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at)
			VALUES ($1, $2, 's1', 'deadlock', 1, 1, 1, 'ACTIVE', now())`, uuid.New(), user.ID)
		done := make(chan struct{})
		var res ReserveResult
		var reserveErr error
		go func() {
			defer close(done)
			res, reserveErr = TryReserve(t.Context(), gw, user.Token, "deadlock-key", reserveBody("s1", "deadlock", 2))
		}()
		waitForBlocked(t, sale.Pool, "ClaimReservation", 1)
		var keyLock int64
		if err := sale.Pool.QueryRow(t.Context(), `SELECT (l.classid::bigint << 32) | l.objid::bigint
			FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			WHERE l.locktype = 'advisory' AND l.granted AND a.query LIKE '-- name: ClaimReservation %'`).Scan(&keyLock); err != nil {
			t.Fatal(err)
		}
		aborted := make(chan error, 1)
		go func() {
			_, err := rival.Exec(t.Context(), `/* rival */ SELECT pg_advisory_xact_lock($1)`, keyLock)
			aborted <- err
		}()
		Eventually(t, 10*time.Second, func() bool {
			var waiting bool
			err := sale.Pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '/* rival */%')`).Scan(&waiting)
			return err == nil && waiting
		})
		// PostgreSQL looks for a deadlock once per wait, so Inventory's wait for
		// the stock row has to be the one that closes the cycle.
		if err := pause.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		// The key lock is only free once Inventory's transaction was aborted: it
		// cannot commit without the stock row.
		if err := <-aborted; err != nil {
			t.Fatalf("Inventory was not the deadlock victim: %v", err)
		}
		if err := rival.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-done
		if reserveErr != nil || res.Status != 200 {
			t.Fatalf("want 200 after retry, got %d %s %v", res.Status, res.Body, reserveErr)
		}
		if stock := CheckStock(t, sale.Pool, "s1", "deadlock", 5); stock.Reserved != 2 || stock.Version != 2 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})

	t.Run("a failed event write rolls everything back", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "atomic", 5, 1)[0]
		// Occupy version 2 so the StockReserved record cannot be written.
		if _, err := sale.Pool.Exec(t.Context(), `INSERT INTO inventory.outbox_events
			(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
			SELECT gen_random_uuid(), aggregate_type, aggregate_id, 2, 'Blocker', 'blocker', '{}'
			FROM inventory.outbox_events WHERE aggregate_id = '{"store_id":"s1","product_id":"atomic"}'`); err != nil {
			t.Fatal(err)
		}
		Reserve(t, gw, user.Token, "atomic-key", reserveBody("s1", "atomic", 2), 503, "SERVICE_UNAVAILABLE")
		if stock := CheckStock(t, sale.Pool, "s1", "atomic", 5); stock.Available != 5 || stock.Version != 1 {
			t.Fatalf("partial commit: %+v", stock)
		}
		if _, err := sale.Pool.Exec(t.Context(), `DELETE FROM inventory.outbox_events WHERE event_type = 'Blocker'`); err != nil {
			t.Fatal(err)
		}
		Reserve(t, gw, user.Token, "atomic-key", reserveBody("s1", "atomic", 1), 200, "")
	})

	t.Run("the database rejects impossible stock and holds", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "guarded", 5, 1)[0]
		EvalSetup(t, gw, "s2", "guarded", 5, 1)
		Reserve(t, gw, user.Token, "", reserveBody("s1", "guarded", 1), 200, "")
		const where = ` WHERE store_id = 's1' AND product_id = 'guarded'`
		for sql, code := range map[string]string{
			`UPDATE inventory.stocks SET available = -1, reserved = 6` + where:      "23514",
			`UPDATE inventory.stocks SET reserved = -1, available = 6` + where:      "23514",
			`UPDATE inventory.stocks SET sold = -1, available = 5` + where:          "23514",
			`UPDATE inventory.stocks SET available = available - 1` + where:         "23514",
			`UPDATE inventory.stocks SET total_stocked = total_stocked + 1` + where: "23514",
			secondHold("ACTIVE", user.ID):                                           "23505",
			secondHold("PAYMENT_PENDING", user.ID):                                  "23505",
		} {
			_, err := sale.Pool.Exec(t.Context(), sql)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != code {
				t.Errorf("%s: want SQLSTATE %s, got %v", sql, code, err)
			}
		}
	})

	t.Run("a key is free again after its retention", func(t *testing.T) {
		sale.Inventories[0].Restart(t, "IDEMPOTENCY_KEY_TTL=1s", "IDEMPOTENCY_CLEANUP_INTERVAL=100ms")
		sale.Gateways[0].Restart(t) // Its pooled connections died with the old process.
		user := EvalSetup(t, gw, "s1", "retained", 5, 1)[0]
		Reserve(t, gw, user.Token, "short", reserveBody("s1", "retained", 1), 200, "")
		var codes []string
		Eventually(t, 10*time.Second, func() bool {
			res, err := TryReserve(t.Context(), gw, user.Token, "short", reserveBody("s1", "retained", 2))
			if err != nil {
				return false
			}
			codes = append(codes, res.Code)
			// The key no longer conflicts, only the live hold does.
			return res.Code == "RESERVATION_CONFLICT"
		})
		if slices.Contains(codes, "") {
			t.Fatalf("an expired key replaced the hold: %v", codes)
		}
		Eventually(t, 10*time.Second, func() bool {
			var n int
			err := sale.Pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.idempotency_keys WHERE user_id = $1`, user.ID).Scan(&n)
			return err == nil && n == 0
		})
	})
}

func secondHold(status, userID string) string {
	return fmt.Sprintf(`INSERT INTO inventory.reservations
		(id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at)
		VALUES (gen_random_uuid(), '%s', 's2', 'guarded', 1, 1, 1, '%s', now())`, userID, status)
}
