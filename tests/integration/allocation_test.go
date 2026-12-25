package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/postgres"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Two points of Flow 02's example: from home the order is near then next, and
// from away only next serves.
const (
	home    = `"latitude":12.9716,"longitude":77.5946`
	away    = `"latitude":12.9300,"longitude":77.6700`
	nowhere = `"latitude":0,"longitude":0`
)

func locationBody(at, productID string, qty int) string {
	return fmt.Sprintf(`{%s,"product_id":%q,"qty":%d}`, at, productID, qty)
}

// seedStores inserts the serviceable stores near (about 1 km from home) and
// next (about 5 km). Call it before Catalog starts, which indexes them.
func seedStores(t *testing.T, s *Stack) {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active)
		VALUES ('near', 'Near', 12.9800, 77.6000, 3000, true),
			('next', 'Next', 12.9500, 77.6400, 7000, true)`); err != nil {
		t.Fatal(err)
	}
}

// stockStores sets up one product at near and next.
func stockStores(t *testing.T, gatewayURL, productID string, near, next int64, users int) []EvalUser {
	t.Helper()
	EvalSetup(t, gatewayURL, "next", productID, next, 1)
	return EvalSetup(t, gatewayURL, "near", productID, near, users)
}

type allocation struct {
	ReservationID string    `json:"reservation_id"`
	StoreID       string    `json:"store_id"`
	ExpiresAt     time.Time `json:"expires_at"`
}

func allocated(t *testing.T, res ReserveResult, storeID string) allocation {
	t.Helper()
	var a allocation
	if err := json.Unmarshal([]byte(res.Body), &a); err != nil || a.ReservationID == "" || a.StoreID != storeID || a.ExpiresAt.IsZero() {
		t.Fatalf("want a Reservation at %q with its deadline, got %s", storeID, res.Body)
	}
	return a
}

func liveReservations(t *testing.T, pool *pgxpool.Pool, userID string) (n int) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.reservations
		WHERE user_id = $1 AND status IN ('ACTIVE', 'PAYMENT_PENDING')`, userID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestReserveByLocation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	seedStores(t, s)
	sale := StartSale(t, s, 2)
	gw := sale.Gateways[0].URL

	t.Run("the nearest store with the full quantity supplies it", func(t *testing.T) {
		users := stockStores(t, gw, "milk", 2, 5, 2)
		res := Reserve(t, gw, users[0].Token, "", locationBody(home, "milk", 5), 200, "")
		got := allocated(t, res, "next")
		validateOpenAPIResponse(t, "/api/cart/reserve", http.MethodPost, res.Status, res.Body)
		if !got.ExpiresAt.Equal(reservationDeadline(t, sale, got.ReservationID)) {
			t.Fatalf("deadline differs from the Reservation: %s", res.Body)
		}
		Reserve(t, gw, users[1].Token, "", reserveBody("near", "milk", 5), 409, "INSUFFICIENT_STOCK")
		allocated(t, Reserve(t, gw, users[1].Token, "", locationBody(home, "milk", 2), 200, ""), "near")
		if stock := CheckStock(t, sale.Pool, "near", "milk", 2); stock.Reserved != 2 {
			t.Fatalf("unexpected near stock: %+v", stock)
		}
		if stock := CheckStock(t, sale.Pool, "next", "milk", 5); stock.Reserved != 5 {
			t.Fatalf("unexpected next stock: %+v", stock)
		}
	})

	t.Run("a quantity is never split across stores", func(t *testing.T) {
		users := stockStores(t, gw, "split", 3, 3, 1)
		Reserve(t, gw, users[0].Token, "", locationBody(home, "split", 5), 409, "INSUFFICIENT_STOCK")
		Reserve(t, gw, users[0].Token, "", locationBody(nowhere, "split", 1), 409, "INSUFFICIENT_STOCK")
		for _, store := range []string{"near", "next"} {
			if stock := CheckStock(t, sale.Pool, store, "split", 3); stock.Version != 1 {
				t.Fatalf("%s changed: %+v", store, stock)
			}
		}
		if n := liveReservations(t, sale.Pool, users[0].ID); n != 0 {
			t.Fatalf("%d Reservations left behind", n)
		}
	})

	t.Run("a repeat returns the Reservation while its store serves the location", func(t *testing.T) {
		users := stockStores(t, gw, "again", 0, 3, 1)
		token := users[0].Token
		first := allocated(t, Reserve(t, gw, token, "", locationBody(home, "again", 3), 200, ""), "next")
		// Nothing is left at next and near now has stock. The hold still wins.
		EvalSetup(t, gw, "near", "again", 3, 1)
		for _, body := range []string{locationBody(home, "again", 3), locationBody(away, "again", 3)} {
			if again := allocated(t, Reserve(t, gw, token, "", body, 200, ""), "next"); again != first {
				t.Fatalf("want %+v, got %+v", first, again)
			}
		}
		// Both request types share the existing-hold rules.
		if res := Reserve(t, gw, token, "", reserveBody("next", "again", 3), 200, ""); res.Body != `{"reservation_id":"`+first.ReservationID+`"}` {
			t.Fatalf("explicit repeat: %s", res.Body)
		}
		Reserve(t, gw, token, "", locationBody(home, "again", 2), 409, "RESERVATION_CONFLICT")
		Reserve(t, gw, token, "", locationBody(nowhere, "again", 3), 409, "RESERVATION_CONFLICT")
		Reserve(t, gw, token, "", reserveBody("near", "again", 3), 409, "RESERVATION_CONFLICT")
		if stock := CheckStock(t, sale.Pool, "near", "again", 3); stock.Version != 2 { // Set up twice.
			t.Fatalf("near changed: %+v", stock)
		}
		if stock := CheckStock(t, sale.Pool, "next", "again", 3); stock.Version != 2 {
			t.Fatalf("next changed: %+v", stock)
		}
	})

	t.Run("an overdue hold is expired before a new one is allocated", func(t *testing.T) {
		users := stockStores(t, gw, "stale", 0, 1, 1)
		first := allocated(t, Reserve(t, gw, users[0].Token, "", locationBody(home, "stale", 1), 200, ""), "next")
		makeOverdue(t, sale, first.ReservationID)
		if next := allocated(t, Reserve(t, gw, users[0].Token, "", locationBody(home, "stale", 1), 200, ""), "next"); next.ReservationID == first.ReservationID {
			t.Fatal("an expired hold was reused")
		}
		CheckStock(t, sale.Pool, "near", "stale", 0)
		CheckStock(t, sale.Pool, "next", "stale", 1)
	})

	t.Run("an Idempotency-Key covers the submitted coordinates", func(t *testing.T) {
		users := stockStores(t, gw, "keyed", 0, 4, 1)
		token := users[0].Token
		first := Reserve(t, gw, token, "loc-1", locationBody(home, "keyed", 2), 200, "")
		got := allocated(t, first, "next")
		for _, body := range []string{
			locationBody(away, "keyed", 2), // Same store, other coordinates.
			reserveBody("next", "keyed", 2),
		} {
			Reserve(t, gw, token, "loc-1", body, 409, "IDEMPOTENCY_CONFLICT")
		}
		makeOverdue(t, sale, got.ReservationID)
		if again := Reserve(t, gw, token, "loc-1", locationBody(home, "keyed", 2), 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		CheckStock(t, sale.Pool, "near", "keyed", 0)
		CheckStock(t, sale.Pool, "next", "keyed", 4)
	})

	t.Run("out of range coordinates are refused", func(t *testing.T) {
		users := stockStores(t, gw, "range", 1, 1, 1)
		for _, at := range []string{
			`"latitude":85.1,"longitude":0`, `"latitude":-85.1,"longitude":0`,
			`"latitude":0,"longitude":180.1`, `"latitude":0,"longitude":-180.1`, `"latitude":1e999,"longitude":0`,
		} {
			Reserve(t, gw, users[0].Token, "", locationBody(at, "range", 1), 400, "INVALID_REQUEST")
		}
		CheckStock(t, sale.Pool, "near", "range", 1)
		CheckStock(t, sale.Pool, "next", "range", 1)
	})

	t.Run("a nearer store that loses a race is rolled back before the next", func(t *testing.T) {
		users := stockStores(t, gw, "race", 2, 2, 1)
		// Another buyer takes near's units while this request waits on them.
		tx, err := sale.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(t.Context(), `UPDATE inventory.stocks SET available = 0, sold = 2
			WHERE store_id = 'near' AND product_id = 'race'`); err != nil {
			t.Fatal(err)
		}
		reply := reserveLater(t, gw, users[0].Token, locationBody(home, "race", 2))
		waitForBlocked(t, sale.Pool, "ReserveStock", 1)
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		res := <-reply
		if res.Status != 200 {
			t.Fatalf("want 200, got %d %s", res.Status, res.Body)
		}
		allocated(t, res, "next")
		if n := liveReservations(t, sale.Pool, users[0].ID); n != 1 {
			t.Fatalf("want one live Reservation, got %d", n)
		}
		CheckStock(t, sale.Pool, "near", "race", 2)
		CheckStock(t, sale.Pool, "next", "race", 2)
	})

	t.Run("a timeout at the nearer store never moves to a farther one", func(t *testing.T) {
		users := stockStores(t, gw, "stuck", 2, 2, 1)
		release := lockInTx(t, sale.Pool, `SELECT 1 FROM inventory.stocks
			WHERE store_id = 'near' AND product_id = 'stuck' FOR NO KEY UPDATE`)
		reply := reserveLater(t, gw, users[0].Token, locationBody(home, "stuck", 2))
		waitForBlocked(t, sale.Pool, "ReserveStock", 1)
		// What statement_timeout does to a debit that waits too long.
		if _, err := sale.Pool.Exec(t.Context(), `SELECT pg_cancel_backend(pid) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '-- name: ReserveStock %'`); err != nil {
			t.Fatal(err)
		}
		if res := <-reply; res.Status != 503 || res.Code != "SERVICE_UNAVAILABLE" {
			t.Fatalf("want 503, got %d %s", res.Status, res.Body)
		}
		release()
		for _, store := range []string{"near", "next"} {
			if stock := CheckStock(t, sale.Pool, store, "stuck", 2); stock.Version != 1 {
				t.Fatalf("%s changed: %+v", store, stock)
			}
		}
	})

	t.Run("simultaneous requests from one Customer make one Reservation", func(t *testing.T) {
		users := stockStores(t, gw, "one", 5, 5, 1)
		results := reserveAll(t, 40, 40, func(ctx context.Context, i int) (ReserveResult, error) {
			// From home the nearest store is near, from away it is next.
			at := []string{home, away}[i/2%2]
			return TryReserve(ctx, sale.Gateways[i%2].URL, users[0].Token, "", locationBody(at, "one", 1))
		})
		var winner string
		for _, res := range results {
			switch {
			case res.Status == 200 && (winner == "" || winner == res.ReservationID):
				winner = res.ReservationID
			case res.Status != 409 || res.Code != "RESERVATION_CONFLICT":
				t.Fatalf("unexpected result: %d %s", res.Status, res.Body)
			}
		}
		if n := liveReservations(t, sale.Pool, users[0].ID); winner == "" || n != 1 {
			t.Fatalf("want one live Reservation, got %d", n)
		}
		near := CheckStock(t, sale.Pool, "near", "one", 5)
		next := CheckStock(t, sale.Pool, "next", "one", 5)
		if near.Reserved+next.Reserved != 1 {
			t.Fatalf("want one unit held: %+v %+v", near, next)
		}
	})

	t.Run("Customers fill the nearest store and then the next", func(t *testing.T) {
		users := stockStores(t, gw, "rush", 5, 5, 40)
		results := reserveAll(t, len(users), 40, func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, sale.Gateways[i%2].URL, users[i].Token, "", locationBody(home, "rush", 1))
		})
		reserved := 0
		for _, res := range results {
			switch {
			case res.Status == 200:
				reserved++
			case res.Status != 409 || res.Code != "INSUFFICIENT_STOCK":
				t.Fatalf("unexpected result: %d %s", res.Status, res.Body)
			}
		}
		near := CheckStock(t, sale.Pool, "near", "rush", 5)
		next := CheckStock(t, sale.Pool, "next", "rush", 5)
		if reserved != 10 || near.Reserved != 5 || next.Reserved != 5 {
			t.Fatalf("%d reserved: %+v %+v", reserved, near, next)
		}
	})
}

// reserveLater sends a reserve that the test expects to block.
func reserveLater(t *testing.T, gatewayURL, token, body string) <-chan ReserveResult {
	reply := make(chan ReserveResult, 1)
	go func() {
		res, err := TryReserve(t.Context(), gatewayURL, token, "", body)
		if err != nil {
			t.Error(err)
		}
		reply <- res
	}()
	return reply
}

func TestReserveByLocationWithoutStoreIndex(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	seedStores(t, s)
	rdb := discoveryRedis(t, s)
	// Without the revision check, only Inventory's notification repairs the index.
	sale := StartSale(t, s, 1)
	sale.Catalog.Restart(t, "GEO_REVISION_INTERVAL=1h")
	gw := sale.Gateways[0].URL
	users := stockStores(t, gw, "lost", 3, 3, 3)
	indexed := func() bool {
		n, err := rdb.Exists(t.Context(), geodiscovery.StoresKey, geodiscovery.MetadataKey).Result()
		return err == nil && n == 2
	}

	if err := rdb.Del(t.Context(), geodiscovery.StoresKey).Err(); err != nil {
		t.Fatal(err)
	}
	res := Reserve(t, gw, users[0].Token, "", locationBody(home, "lost", 1), 503, "SERVICE_UNAVAILABLE")
	validateOpenAPIResponse(t, "/api/cart/reserve", http.MethodPost, res.Status, res.Body)
	if stock := CheckStock(t, sale.Pool, "near", "lost", 3); stock.Version != 1 {
		t.Fatalf("stock changed without an index: %+v", stock)
	}
	Reserve(t, gw, users[1].Token, "", reserveBody("near", "lost", 1), 200, "")
	Eventually(t, 5*time.Second, indexed)

	sale.Catalog.Kill(t)
	allocated(t, Reserve(t, gw, users[0].Token, "", locationBody(home, "lost", 1), 200, ""), "near")
	// Nobody can rebuild now, and explicit stores still do not need the index.
	if err := rdb.Del(t.Context(), geodiscovery.MetadataKey).Err(); err != nil {
		t.Fatal(err)
	}
	// More than would open the Gateway's reservation circuit, were they counted.
	for range 12 {
		Reserve(t, gw, users[2].Token, "", locationBody(home, "lost", 1), 503, "SERVICE_UNAVAILABLE")
	}
	Reserve(t, gw, users[2].Token, "", reserveBody("near", "lost", 1), 200, "")
	CheckStock(t, sale.Pool, "near", "lost", 3)
	CheckStock(t, sale.Pool, "next", "lost", 3)
}
