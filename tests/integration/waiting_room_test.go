package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Flow 07 §§7.3–7.5 and §7.9. Capacity never refills while a test looks at the
// queue: admissions(n) lets n Customers per product in and then nobody. A test
// that wants the queue to move restarts Inventory with moving.
func admissions(n int) []string {
	return []string{"WAITING_ROOM_ADMISSIONS=" + strconv.Itoa(n), "WAITING_ROOM_INTERVAL=1h",
		"WAITING_ROOM_INACTIVITY=5m", "WAITING_ROOM_IDLE_TTL=10m"}
}

// moving always has capacity for exactly the oldest place.
var moving = []string{"WAITING_ROOM_ADMISSIONS=1", "WAITING_ROOM_INTERVAL=1ms"}

func restartInventories(t *testing.T, sale *Sale, env ...string) {
	t.Helper()
	for i, inventory := range sale.Inventories {
		inventory.Restart(t, env...)
		sale.Gateways[i].Restart(t)
	}
}

// makeFlash marks a product that evaluation setup has created.
func makeFlash(t *testing.T, sale *Sale, productID string) {
	t.Helper()
	for _, sql := range []string{
		`UPDATE catalog.products SET is_flash_sale = true WHERE id = $1`,
		`UPDATE inventory.product_projection SET is_flash_sale = true WHERE product_id = $1`,
	} {
		if tag, err := sale.Pool.Exec(t.Context(), sql, productID); err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("mark %s as flash: %v %v", productID, tag, err)
		}
	}
}

func flashSetup(t *testing.T, sale *Sale, storeID, productID string, stock int64, users int) []EvalUser {
	t.Helper()
	out := EvalSetup(t, sale.Gateways[0].URL, storeID, productID, stock, users)
	makeFlash(t, sale, productID)
	return out
}

// place returns the position in a queued answer, which must be complete.
func place(t *testing.T, res ReserveResult) int {
	t.Helper()
	var body struct {
		Code, Message string
		Position      int
		RetryAfter    int `json:"retry_after"`
	}
	if err := json.Unmarshal([]byte(res.Body), &body); err != nil || res.Status != 429 || body.Code != "WAITING_ROOM" ||
		body.Message == "" || body.Position < 1 || body.RetryAfter != 1 || res.Header.Get("Retry-After") != "1" {
		t.Fatalf("want a place in the waiting room, got %d %s (Retry-After %q)", res.Status, res.Body, res.Header.Get("Retry-After"))
	}
	return body.Position
}

func wantPlace(t *testing.T, gatewayURL, token, body string, want int) {
	t.Helper()
	if got := place(t, Reserve(t, gatewayURL, token, "", body, 429, "WAITING_ROOM")); got != want {
		t.Fatalf("want position %d, got %d", want, got)
	}
}

func TestWaitingRoom(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	seedStores(t, s)
	rdb := discoveryRedis(t, s)
	sale := StartSale(t, s, 2, admissions(2)...)
	gateway := func(i int) string { return sale.Gateways[i%2].URL }
	gw := gateway(0)

	t.Run("an ordinary product never queues", func(t *testing.T) {
		for i, user := range EvalSetup(t, gw, "s1", "plain", 10, 6) {
			Reserve(t, gateway(i), user.Token, "", reserveBody("s1", "plain", 1), 200, "")
		}
		CheckStock(t, sale.Pool, "s1", "plain", 10)
	})

	t.Run("replicas share capacity and admit the queue in order", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "milk", 4, 20)
		body := reserveBody("s1", "milk", 1)
		var queue []EvalUser
		positions := map[string]int{}
		for i, res := range reserveAll(t, len(users), len(users), func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, gateway(i), users[i].Token, "", body)
		}) {
			if res.Status == 200 {
				continue
			}
			positions[users[i].ID] = place(t, res)
			queue = append(queue, users[i])
		}
		slices.SortFunc(queue, func(a, b EvalUser) int { return positions[a.ID] - positions[b.ID] })
		for i, user := range queue {
			if positions[user.ID] != i+1 {
				t.Fatalf("positions are not 1 to %d: %v", len(queue), positions)
			}
		}
		// Reserved at version 3: setup, then one change per admitted Customer.
		if stock := CheckStock(t, sale.Pool, "s1", "milk", 4); len(queue) != 18 || stock.Reserved != 2 || stock.Version != 3 {
			t.Fatalf("want 2 admitted and 18 queued, got %d queued and %+v", len(queue), stock)
		}

		// Everyone retries on two devices at once, one per replica.
		for i, res := range reserveAll(t, 2*len(queue), 2*len(queue), func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, gateway(i), queue[i/2].Token, "", body)
		}) {
			if got := place(t, res); got != i/2+1 {
				t.Fatalf("a retry moved from %d to %d", i/2+1, got)
			}
		}

		restartInventories(t, sale, moving...)
		defer restartInventories(t, sale, admissions(2)...)
		for i := len(queue) - 1; i > 0; i-- {
			wantPlace(t, gateway(i), queue[i].Token, body, i+1)
		}
		for i, user := range queue {
			if last := len(queue) - 1; i < last {
				wantPlace(t, gateway(i), queue[last].Token, body, last-i+1)
			}
			// Only the stock update, after admission, reports the shortage.
			if i < 2 {
				Reserve(t, gateway(i), user.Token, "", body, 200, "")
			} else {
				Reserve(t, gateway(i), user.Token, "", body, 409, "INSUFFICIENT_STOCK")
			}
		}
		if stock := CheckStock(t, sale.Pool, "s1", "milk", 4); stock.Reserved != 4 {
			t.Fatalf("want all units held: %+v", stock)
		}
	})

	t.Run("a sold out product still queues", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "gone", 0, 3)
		body := reserveBody("s1", "gone", 1)
		Reserve(t, gateway(0), users[0].Token, "", body, 409, "INSUFFICIENT_STOCK")
		Reserve(t, gateway(1), users[1].Token, "", body, 409, "INSUFFICIENT_STOCK")
		wantPlace(t, gw, users[2].Token, body, 1)
		CheckStock(t, sale.Pool, "s1", "gone", 0)
	})

	t.Run("a Customer who holds the Reservation never queues", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "held", 10, 3)
		body := reserveBody("s1", "held", 2)
		first := Reserve(t, gw, users[0].Token, "", body, 200, "")
		second := Reserve(t, gw, users[1].Token, "", body, 200, "")
		wantPlace(t, gw, users[2].Token, body, 1)

		for i := range 4 {
			if again := Reserve(t, gateway(i), users[0].Token, "", body, 200, ""); again.ReservationID != first.ReservationID {
				t.Fatalf("want %s, got %s", first.ReservationID, again.Body)
			}
		}
		Reserve(t, gw, users[0].Token, "", reserveBody("s1", "held", 1), 409, "RESERVATION_CONFLICT")
		expectCartResponse(t, gw, users[0].Token, http.MethodGet, "", "", 200, "")
		expectCartResponse(t, gw, users[0].Token, http.MethodPatch, first.ReservationID, `{"qty":3}`, 200, "")
		expectCartResponse(t, gw, users[0].Token, http.MethodDelete, first.ReservationID, "", 204, "")

		// Without a live Reservation they are new Customers again.
		wantPlace(t, gw, users[0].Token, body, 2)
		makeOverdue(t, sale, second.ReservationID)
		wantPlace(t, gw, users[1].Token, body, 3)
		CheckStock(t, sale.Pool, "s1", "held", 10)
	})

	t.Run("a Reservation that ends during the request does not admit a new one", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "brief", 10, 2)
		body := reserveBody("s1", "brief", 1)
		held := Reserve(t, gw, users[0].Token, "", body, 200, "")
		Reserve(t, gw, users[1].Token, "", body, 200, "")
		tx, err := sale.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(t.Context(), `UPDATE inventory.reservations
			SET expires_at = now() - interval '1 second' WHERE id = $1`, held.ReservationID); err != nil {
			t.Fatal(err)
		}
		reply := reserveLater(t, gw, users[0].Token, body)
		waitForBlocked(t, sale.Pool, "LockLiveReservation", 1)
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := place(t, <-reply); got != 1 {
			t.Fatalf("want position 1, got %d", got)
		}
		if stock := CheckStock(t, sale.Pool, "s1", "brief", 10); stock.Reserved != 1 {
			t.Fatalf("want only the other Customer's unit held: %+v", stock)
		}
	})

	t.Run("a queued answer does not consume the Idempotency-Key", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "keyed", 10, 3)
		one, two := reserveBody("s1", "keyed", 1), reserveBody("s1", "keyed", 2)
		first := Reserve(t, gw, users[0].Token, "k", one, 200, "")
		Reserve(t, gw, users[1].Token, "k", one, 200, "")
		// A consumed key would refuse the other payload.
		for _, body := range []string{one, two, one} {
			if got := place(t, Reserve(t, gw, users[2].Token, "k", body, 429, "WAITING_ROOM")); got != 1 {
				t.Fatalf("want position 1, got %d", got)
			}
		}
		// A retained key replays its result, even after the Reservation ended.
		makeOverdue(t, sale, first.ReservationID)
		if again := Reserve(t, gw, users[0].Token, "k", one, 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		Reserve(t, gw, users[0].Token, "k", two, 409, "IDEMPOTENCY_CONFLICT")
		CheckStock(t, sale.Pool, "s1", "keyed", 10)
	})

	t.Run("congestion at the nearest store never moves to a farther one", func(t *testing.T) {
		users := stockStores(t, gw, "busy", 5, 5, 4)
		makeFlash(t, sale, "busy")
		body := locationBody(home, "busy", 1)
		allocated(t, Reserve(t, gateway(0), users[0].Token, "", body, 200, ""), "near")
		allocated(t, Reserve(t, gateway(1), users[1].Token, "", body, 200, ""), "near")
		wantPlace(t, gateway(0), users[2].Token, body, 1)
		// Both request types share the queue of the store.
		wantPlace(t, gateway(1), users[2].Token, reserveBody("near", "busy", 1), 1)
		wantPlace(t, gateway(1), users[3].Token, reserveBody("near", "busy", 1), 2)
		if stock := CheckStock(t, sale.Pool, "next", "busy", 5); stock.Version != 1 {
			t.Fatalf("next changed: %+v", stock)
		}
		// Another store has a queue of its own.
		Reserve(t, gw, users[3].Token, "", reserveBody("next", "busy", 1), 200, "")
		CheckStock(t, sale.Pool, "near", "busy", 5)
		CheckStock(t, sale.Pool, "next", "busy", 5)
	})

	t.Run("a confirmed shortage is admitted once more at the next store", func(t *testing.T) {
		users := stockStores(t, gw, "far", 0, 5, 4)
		makeFlash(t, sale, "far")
		body := locationBody(home, "far", 1)
		// Two each fit through both stores only if a request is counted once
		// per store.
		allocated(t, Reserve(t, gateway(0), users[0].Token, "", body, 200, ""), "next")
		allocated(t, Reserve(t, gateway(1), users[1].Token, "", body, 200, ""), "next")
		wantPlace(t, gw, users[2].Token, body, 1)
		wantPlace(t, gw, users[3].Token, reserveBody("next", "far", 1), 1)
		CheckStock(t, sale.Pool, "near", "far", 0)
		CheckStock(t, sale.Pool, "next", "far", 5)
	})

	t.Run("IDs that share a separator have queues of their own", func(t *testing.T) {
		left := flashSetup(t, sale, "a:b", "c", 5, 3)
		right := flashSetup(t, sale, "a", "b:c", 5, 1)
		for _, user := range left[:2] {
			Reserve(t, gw, user.Token, "", reserveBody("a:b", "c", 1), 200, "")
		}
		wantPlace(t, gw, left[2].Token, reserveBody("a:b", "c", 1), 1)
		Reserve(t, gw, right[0].Token, "", reserveBody("a", "b:c", 1), 200, "")
		CheckStock(t, sale.Pool, "a:b", "c", 5)
		CheckStock(t, sale.Pool, "a", "b:c", 5)
	})

	t.Run("abandoned places are dropped 100 at a time", func(t *testing.T) {
		const gone = 150
		users := flashSetup(t, sale, "s1", "left", 5, gone+3)
		body := reserveBody("s1", "left", 1)
		for _, user := range users[:2] {
			Reserve(t, gw, user.Token, "", body, 200, "")
		}
		abandoned, stays := users[2:gone+2], users[gone+2]
		for _, res := range reserveAll(t, gone, 30, func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, gateway(i), abandoned[i].Token, "", body)
		}) {
			place(t, res)
		}
		wantPlace(t, gw, stays.Token, body, gone+1)

		// Let the inactivity deadlines of all but the last pass, in order.
		overdue := make([]redis.Z, gone)
		for i, user := range abandoned {
			overdue[i] = redis.Z{Score: float64(i + 1), Member: user.ID}
		}
		if n, err := rdb.ZAddArgs(t.Context(), "waiting:s1:left:expiry", redis.ZAddArgs{XX: true, Ch: true, Members: overdue}).Result(); err != nil || n != gone {
			t.Fatalf("aged %d places: %v", n, err)
		}
		// One request removes 100. The last to leave was not among them, and
		// still rejoins at the back: 49 others, the one who stayed, then them.
		wantPlace(t, gw, abandoned[gone-1].Token, body, 51)
		wantPlace(t, gateway(1), stays.Token, body, 1)
		wantPlace(t, gateway(1), abandoned[gone-1].Token, body, 2)
		wantPlace(t, gw, abandoned[0].Token, body, 3)
		CheckStock(t, sale.Pool, "s1", "left", 5)
	})

	t.Run("an unused place expires", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "idle", 5, 4)
		body := reserveBody("s1", "idle", 1)
		for _, user := range users[:2] {
			Reserve(t, gw, user.Token, "", body, 200, "")
		}
		restartInventories(t, sale, "WAITING_ROOM_INACTIVITY=300ms")
		defer restartInventories(t, sale, admissions(2)...)
		wantPlace(t, gw, users[2].Token, body, 1)
		Eventually(t, 10*time.Second, func() bool {
			return place(t, Reserve(t, gateway(1), users[3].Token, "", body, 429, "WAITING_ROOM")) == 1
		})
		CheckStock(t, sale.Pool, "s1", "idle", 5)
	})

	t.Run("Customers rejoin after the state is lost", func(t *testing.T) {
		users := flashSetup(t, sale, "s1", "lost", 10, 6)
		body := reserveBody("s1", "lost", 1)
		for _, user := range users[:2] {
			Reserve(t, gw, user.Token, "", body, 200, "")
		}
		for i, user := range users[2:] {
			wantPlace(t, gw, user.Token, body, i+1)
		}
		keys, err := rdb.Keys(t.Context(), "waiting:s1:lost:*").Result()
		if err != nil || len(keys) == 0 {
			t.Fatalf("no waiting room state: %v", err)
		}
		if err := rdb.Del(t.Context(), keys...).Err(); err != nil {
			t.Fatal(err)
		}
		// Whoever retries first is first, whatever their place was.
		Reserve(t, gw, users[5].Token, "", body, 200, "")
		Reserve(t, gw, users[4].Token, "", body, 200, "")
		wantPlace(t, gw, users[3].Token, body, 1)
		wantPlace(t, gw, users[2].Token, body, 2)
		if stock := CheckStock(t, sale.Pool, "s1", "lost", 10); stock.Reserved != 4 {
			t.Fatalf("want 4 units held: %+v", stock)
		}
	})
}

func TestWaitingRoomRedis(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	proxy := NewRedisProxy(t, s)
	// Only Inventory loses Redis, so the Gateway's own checks still pass.
	sale := StartSale(t, s, 1, append(admissions(2), "REDIS_URL="+proxy.URL, "PG_CUSTOMER_MAX=1", "WAITING_ROOM_TIMEOUT=1m")...)
	gw := sale.Gateways[0].URL
	flash, plain := reserveBody("s1", "flash", 1), reserveBody("s1", "plain", 1)
	users := flashSetup(t, sale, "s1", "flash", 10, 5)
	calm := EvalSetup(t, gw, "s1", "plain", 10, 2)

	// The only customer connection is free while admission is being decided.
	held, release := proxy.HoldNextScript(t)
	reply := reserveLater(t, gw, users[0].Token, flash)
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("no admission check reached Redis")
	}
	Reserve(t, gw, calm[0].Token, "", plain, 200, "")
	release()
	first := <-reply
	if first.Status != 200 {
		t.Fatalf("want 200, got %d %s", first.Status, first.Body)
	}
	Reserve(t, gw, users[1].Token, "", flash, 200, "")
	wantPlace(t, gw, users[2].Token, flash, 1)
	wantPlace(t, gw, users[3].Token, flash, 2)

	proxy.Cut()
	// Enough refusals to open a circuit that counted them (Flow 07 §7.7.2).
	for range 25 {
		res := Reserve(t, gw, users[4].Token, "", flash, 503, "WAITING_ROOM_UNAVAILABLE")
		if res.Header.Get("Retry-After") != "5" {
			t.Fatalf("want Retry-After 5, got %q", res.Header.Get("Retry-After"))
		}
	}
	if again := Reserve(t, gw, users[0].Token, "", flash, 200, ""); again.ReservationID != first.ReservationID {
		t.Fatalf("want %s, got %s", first.ReservationID, again.Body)
	}
	Reserve(t, gw, calm[1].Token, "", plain, 200, "")
	expectCartResponse(t, gw, users[0].Token, http.MethodGet, "", "", 200, "")
	if stock := CheckStock(t, sale.Pool, "s1", "flash", 10); stock.Reserved != 2 {
		t.Fatalf("want 2 units held: %+v", stock)
	}

	proxy.Restore()
	Eventually(t, 10*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, users[4].Token, "", flash)
		return err == nil && res.Code == "WAITING_ROOM"
	})
	for i, user := range users[2:] { // Surviving places are kept.
		wantPlace(t, gw, user.Token, flash, i+1)
	}
	CheckStock(t, sale.Pool, "s1", "flash", 10)
	CheckStock(t, sale.Pool, "s1", "plain", 10)
}
