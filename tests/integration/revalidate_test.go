package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/postgres"
)

// Locations for seedStores' near and next, plus far, which TestRevalidate adds:
// from away next then far serve, and from north only near does.
const (
	awayBody  = `{` + away + `}`
	northBody = `{"latitude":13.0,"longitude":77.59}`
)

type revalidatedLine struct {
	ReservationID string  `json:"reservation_id"`
	ProductID     string  `json:"product_id"`
	Status        string  `json:"status"`
	StoreID       *string `json:"store_id"`
}

func (l revalidatedLine) String() string {
	store := "null"
	if l.StoreID != nil {
		store = *l.StoreID
	}
	return l.ProductID + " " + l.Status + " " + store
}

func tryRevalidate(ctx context.Context, gw, token, body string) (ReserveResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gw+"/api/cart/revalidate", bytes.NewBufferString(body))
	if err != nil {
		return ReserveResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := reserveClient.Do(req)
	if err != nil {
		return ReserveResult{}, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return ReserveResult{}, err
	}
	out := ReserveResult{Status: res.StatusCode, Body: string(raw)}
	json.Unmarshal(raw, &out)
	return out, nil
}

// revalidateLater sends a revalidation that the test expects to block.
func revalidateLater(t *testing.T, gw, token, body string) <-chan ReserveResult {
	reply := make(chan ReserveResult, 1)
	go func() {
		res, err := tryRevalidate(t.Context(), gw, token, body)
		if err != nil {
			t.Error(err)
		}
		reply <- res
	}()
	return reply
}

// wantLines asserts a 200 with exactly these "product status store" lines.
func wantLines(t *testing.T, res ReserveResult, want ...string) {
	t.Helper()
	var out struct {
		Items []revalidatedLine `json:"items"`
	}
	if res.Status != 200 {
		t.Fatalf("revalidate: want 200, got %d %s", res.Status, res.Body)
	}
	validateOpenAPIResponse(t, "/api/cart/revalidate", http.MethodPost, res.Status, res.Body)
	if err := json.Unmarshal([]byte(res.Body), &out); err != nil || out.Items == nil {
		t.Fatalf("revalidate body: %s (%v)", res.Body, err)
	}
	var got []string
	for _, line := range out.Items {
		got = append(got, line.String())
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("revalidate: want %q, got %s", want, res.Body)
	}
}

func revalidate(t *testing.T, gw, token, body string, want ...string) {
	t.Helper()
	res, err := tryRevalidate(t.Context(), gw, token, body)
	if err != nil {
		t.Fatal(err)
	}
	wantLines(t, res, want...)
}

// migrationDelta returns the delta of the last event of a stock row, which must
// be a StockAdjusted with reason.
func migrationDelta(t *testing.T, sale *Sale, storeID, productID, reason, id string) int64 {
	t.Helper()
	all := StockEvents(t, sale.Pool, storeID, productID)
	last := all[len(all)-1]
	var data struct {
		ReservationID string `json:"reservation_id"`
		Reason        string `json:"reason"`
		Delta         int64  `json:"quantity_delta"`
		Available     int64  `json:"available_qty"`
	}
	if err := json.Unmarshal(last.Data, &data); err != nil || last.EventType != "StockAdjusted" || data.Reason != reason || data.ReservationID != id {
		t.Fatalf("want %s at %s, got %s %s (%v)", reason, storeID, last.EventType, last.Data, err)
	}
	var available int64
	if err := sale.Pool.QueryRow(t.Context(), `SELECT available FROM inventory.stocks WHERE store_id = $1 AND product_id = $2`,
		storeID, productID).Scan(&available); err != nil || available != data.Available {
		t.Fatalf("%s reports %d available, stock has %d (%v)", reason, data.Available, available, err)
	}
	return data.Delta
}

func TestRevalidate(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	seedStores(t, s)
	// far serves away from farther than next, and sorts before near and next.
	execSQL(t, s, `INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m, is_active)
		VALUES ('far', 'Far', 12.9, 77.7, 6000, true)`)
	sale := StartSale(t, s, 2)
	gw := sale.Gateways[0].URL
	// unchanged asserts that a product's rows were only ever set up and reserved.
	unchanged := func(t *testing.T, product, store string, seeded, version int64) {
		t.Helper()
		if stock := CheckStock(t, sale.Pool, store, product, seeded); stock.Version != version {
			t.Fatalf("%s %s changed: %+v", store, product, stock)
		}
	}

	t.Run("each Reservation is kept, moved or released", func(t *testing.T) {
		const stay, bread, jam, eggs, paid = "stay", "bread", "jam", "eggs", "paid"
		user := EvalSetup(t, gw, "near", bread, 5, 1)[0]
		token := user.Token
		for _, seed := range []struct {
			store, product string
			qty            int64
		}{
			{"next", bread, 5}, {"far", bread, 5},
			{"next", stay, 5}, {"far", stay, 5},
			{"near", jam, 5}, {"next", jam, 1}, {"far", jam, 5},
			{"near", eggs, 5}, {"next", eggs, 1}, {"far", eggs, 0},
			{"near", paid, 5}, {"next", paid, 5},
		} {
			EvalSetup(t, gw, seed.store, seed.product, seed.qty, 1)
		}
		ids := map[string]string{}
		for product, store := range map[string]string{bread: "near", stay: "far", jam: "near", eggs: "near", paid: "near"} {
			ids[product] = Reserve(t, gw, token, "", reserveBody(store, product, 2), 200, "").ReservationID
		}
		makePending(t, sale, ids[paid], time.Minute)
		before := map[string]cartTestItem{}
		for _, item := range getCart(t, gw, token).Items {
			before[item.ProductID] = item
		}

		revalidate(t, gw, token, awayBody,
			"stay RETAINED far", "bread MIGRATED next", "jam MIGRATED far", "eggs UNAVAILABLE null", "paid UNCHANGED near")

		after := getCart(t, gw, token).Items
		if len(after) != 4 {
			t.Fatalf("want 4 lines, got %+v", after)
		}
		for _, item := range after {
			want := before[item.ProductID]
			switch item.ProductID {
			case bread:
				want.StoreID = "next"
			case jam:
				want.StoreID = "far"
			}
			if item.ReservationID != want.ReservationID || item.StoreID != want.StoreID || item.Qty != want.Qty ||
				item.UnitPrice != want.UnitPrice || !item.ExpiresAt.Equal(want.ExpiresAt) || item.Status != want.Status {
				t.Fatalf("want %+v, got %+v", want, item)
			}
		}
		if d := migrationDelta(t, sale, "near", bread, "MIGRATION_SOURCE", ids[bread]); d != 2 {
			t.Fatalf("source delta %d", d)
		}
		if d := migrationDelta(t, sale, "next", bread, "MIGRATION_DESTINATION", ids[bread]); d != -2 {
			t.Fatalf("destination delta %d", d)
		}
		for _, env := range StockEvents(t, sale.Pool, "near", bread) {
			if env.EventType == "ReservationReleased" {
				t.Fatal("a move wrote a release event")
			}
		}
		released := StockEvents(t, sale.Pool, "near", eggs)
		if last := released[len(released)-1]; last.EventType != "ReservationReleased" {
			t.Fatalf("want ReservationReleased, got %s", last.EventType)
		}

		// A retry repeats nothing.
		revalidate(t, gw, token, awayBody, "stay RETAINED far", "bread RETAINED next", "jam RETAINED far", "paid UNCHANGED near")
		unchanged(t, bread, "near", 5, 3)
		unchanged(t, bread, "next", 5, 2)
		unchanged(t, bread, "far", 5, 1)
		unchanged(t, jam, "near", 5, 3)
		unchanged(t, jam, "next", 1, 1)
		unchanged(t, jam, "far", 5, 2)
		unchanged(t, stay, "far", 5, 2)
		unchanged(t, stay, "next", 5, 1)
		unchanged(t, eggs, "near", 5, 3)
		unchanged(t, eggs, "next", 1, 1)
		unchanged(t, paid, "near", 5, 2)
		unchanged(t, paid, "next", 5, 1)

		// Cancelling a moved Reservation returns its units to the new store only.
		expectCartResponse(t, gw, token, http.MethodDelete, ids[bread], "", 204, "")
		atNext := StockEvents(t, sale.Pool, "next", bread)
		if last := atNext[len(atNext)-1]; len(atNext) != 3 || last.EventType != "ReservationReleased" {
			t.Fatalf("want one ReservationReleased at next, got %+v", atNext)
		}
		if stock := CheckStock(t, sale.Pool, "next", bread, 5); stock.Available != 5 {
			t.Fatalf("cancelled units are not back at next: %+v", stock)
		}
		unchanged(t, bread, "near", 5, 3)
	})

	t.Run("moves in opposite directions at once", func(t *testing.T) {
		const product, n = "swap", 10
		north := EvalSetup(t, gw, "near", product, 3*n, n)
		south := EvalSetup(t, gw, "next", product, 3*n, n)
		for i := range n {
			Reserve(t, gw, north[i].Token, "", reserveBody("near", product, 2), 200, "")
			Reserve(t, gw, south[i].Token, "", reserveBody("next", product, 1), 200, "")
		}
		// Both directions queue on near, the first row in key order.
		unlock := lockStock(t, sale, "near", product)
		toNext := revalidateLater(t, gw, north[0].Token, awayBody)
		toNear := revalidateLater(t, sale.Gateways[1].URL, south[0].Token, northBody)
		waitForBlocked(t, sale.Pool, "LockStocksForMove", 2)
		unlock()
		wantLines(t, <-toNext, "swap MIGRATED next")
		wantLines(t, <-toNear, "swap MIGRATED near")

		results := reserveAll(t, 2*(n-1), 2*(n-1), func(ctx context.Context, i int) (ReserveResult, error) {
			if i%2 == 0 {
				return tryRevalidate(ctx, sale.Gateways[0].URL, north[1+i/2].Token, awayBody)
			}
			return tryRevalidate(ctx, sale.Gateways[1].URL, south[1+i/2].Token, northBody)
		})
		for i, res := range results {
			wantLines(t, res, []string{"swap MIGRATED next", "swap MIGRATED near"}[i%2])
		}
		near := CheckStock(t, sale.Pool, "near", product, 3*n)
		next := CheckStock(t, sale.Pool, "next", product, 3*n)
		if near.Reserved != n || next.Reserved != 2*n {
			t.Fatalf("unexpected stock: %+v %+v", near, next)
		}
	})

	t.Run("a Reservation that expires before its turn is not revived", func(t *testing.T) {
		const first, second = "first", "second"
		user := EvalSetup(t, gw, "near", first, 2, 1)[0]
		EvalSetup(t, gw, "next", first, 2, 1)
		EvalSetup(t, gw, "near", second, 2, 1)
		EvalSetup(t, gw, "next", second, 2, 1)
		Reserve(t, gw, user.Token, "", reserveBody("near", first, 1), 200, "")
		id := Reserve(t, gw, user.Token, "", reserveBody("near", second, 1), 200, "").ReservationID
		unlock := lockStock(t, sale, "next", first)
		reply := revalidateLater(t, gw, user.Token, awayBody)
		waitForBlocked(t, sale.Pool, "LockStocksForMove", 1)
		makeOverdue(t, sale, id)
		waitForStatus(t, sale, id, "EXPIRED") // By the sweeper.
		unlock()
		wantLines(t, <-reply, "first MIGRATED next")
		wantExpired(t, sale, "near", second, id)
		CheckStock(t, sale.Pool, "near", first, 2)
		CheckStock(t, sale.Pool, "next", first, 2)
		CheckStock(t, sale.Pool, "near", second, 2)
		unchanged(t, second, "next", 2, 1)
	})

	t.Run("a deadline that passes while the move waits expires the Reservation", func(t *testing.T) {
		const product = "late"
		user := EvalSetup(t, gw, "near", product, 2, 1)[0]
		EvalSetup(t, gw, "next", product, 2, 1)
		id := Reserve(t, gw, user.Token, "", reserveBody("near", product, 2), 200, "").ReservationID
		unlock := lockStock(t, sale, "next", product)
		execSQL(t, s, `UPDATE inventory.reservations SET expires_at = now() + interval '2 seconds' WHERE id = '`+id+`'`)
		reply := revalidateLater(t, gw, user.Token, awayBody)
		waitForBlocked(t, sale.Pool, "LockStocksForMove", 1)
		Eventually(t, 10*time.Second, func() bool {
			var due bool
			err := sale.Pool.QueryRow(t.Context(), `SELECT expires_at <= clock_timestamp()
				FROM inventory.reservations WHERE id = $1`, id).Scan(&due)
			return err == nil && due
		})
		unlock()
		wantLines(t, <-reply)
		wantExpired(t, sale, "near", product, id)
		unchanged(t, product, "near", 2, 3)
		unchanged(t, product, "next", 2, 1)
	})

	t.Run("a database error rolls the line back", func(t *testing.T) {
		const product = "stuck"
		user := EvalSetup(t, gw, "near", product, 2, 1)[0]
		EvalSetup(t, gw, "next", product, 2, 1)
		Reserve(t, gw, user.Token, "", reserveBody("near", product, 2), 200, "")
		release := lockStock(t, sale, "next", product)
		reply := revalidateLater(t, gw, user.Token, awayBody)
		waitForBlocked(t, sale.Pool, "LockStocksForMove", 1)
		// What statement_timeout does to a lock that waits too long.
		if _, err := sale.Pool.Exec(t.Context(), `SELECT pg_cancel_backend(pid) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '-- name: LockStocksForMove %'`); err != nil {
			t.Fatal(err)
		}
		if res := <-reply; res.Status != 503 || res.Code != "SERVICE_UNAVAILABLE" {
			t.Fatalf("want 503, got %d %s", res.Status, res.Body)
		}
		release()
		unchanged(t, product, "near", 2, 2)
		unchanged(t, product, "next", 2, 1)
		revalidate(t, gw, user.Token, awayBody, "stuck MIGRATED next")
		CheckStock(t, sale.Pool, "near", product, 2)
		CheckStock(t, sale.Pool, "next", product, 2)
	})

	t.Run("bad requests are refused", func(t *testing.T) {
		user := EvalSetup(t, gw, "near", "bad", 1, 1)[0]
		for _, body := range []string{
			``, `{}`, `{"latitude":0}`, `{"latitude":86,"longitude":0}`, `{"latitude":null,"longitude":0}`,
			`{"latitude":0,"longitude":0,"user_id":"x"}`,
		} {
			if res, err := tryRevalidate(t.Context(), gw, user.Token, body); err != nil || res.Status != 400 || res.Code != "INVALID_REQUEST" {
				t.Fatalf("%q: want 400, got %d %s (%v)", body, res.Status, res.Body, err)
			}
		}
		if res, err := tryRevalidate(t.Context(), gw, "", awayBody); err != nil || res.Status != 401 {
			t.Fatalf("want 401, got %d %s (%v)", res.Status, res.Body, err)
		}
		revalidate(t, gw, user.Token, awayBody)
	})

	t.Run("a missing store index changes nothing", func(t *testing.T) {
		const product = "lost"
		user := EvalSetup(t, gw, "near", product, 2, 1)[0]
		EvalSetup(t, gw, "next", product, 2, 1)
		Reserve(t, gw, user.Token, "", reserveBody("near", product, 1), 200, "")
		if err := discoveryRedis(t, s).Del(t.Context(), geodiscovery.StoresKey).Err(); err != nil {
			t.Fatal(err)
		}
		if res, err := tryRevalidate(t.Context(), gw, user.Token, awayBody); err != nil || res.Status != 503 || res.Code != "SERVICE_UNAVAILABLE" {
			t.Fatalf("want 503, got %d %s (%v)", res.Status, res.Body, err)
		}
		unchanged(t, product, "near", 2, 2)
		unchanged(t, product, "next", 2, 1)
	})
}

// execSQL runs one statement on the stack's database.
func execSQL(t *testing.T, s *Stack, sql string) {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
}

func TestRevalidateRacesCheckout(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	seedStores(t, s)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual")
	gw := cs.Gateways[0].URL
	sale := &Sale{Pool: cs.Pool}
	hold := func(t *testing.T, product string) (EvalUser, string) {
		t.Helper()
		user := EvalSetup(t, gw, "near", product, 5, 1)[0]
		EvalSetup(t, gw, "next", product, 5, 1)
		return user, Reserve(t, gw, user.Token, "", reserveBody("near", product, 2), 200, "").ReservationID
	}
	checkoutLater := func(t *testing.T, token, id string) <-chan CheckoutResult {
		reply := make(chan CheckoutResult, 1)
		go func() {
			res, err := TryCheckout(t.Context(), gw, token, "key-"+id, checkoutBody(id))
			if err != nil {
				t.Error(err)
			}
			reply <- res
		}()
		return reply
	}

	t.Run("a move first is what checkout binds", func(t *testing.T) {
		const product = "move-first"
		user, id := hold(t, product)
		unlock := lockStock(t, sale, "next", product)
		moved := revalidateLater(t, gw, user.Token, awayBody)
		waitForBlocked(t, sale.Pool, "LockStocksForMove", 1)
		checkout := checkoutLater(t, user.Token, id)
		waitForBlocked(t, sale.Pool, "LockReservationByID", 1)
		unlock()
		wantLines(t, <-moved, "move-first MIGRATED next")
		res := <-checkout
		if res.Status != 200 {
			t.Fatalf("checkout: %d %s", res.Status, res.Body)
		}
		body := manualSuccess(t, cs, res.ID)
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
		Eventually(t, 8*time.Second, func() bool {
			return GetOrder(t, gw, user.Token, res.ID, 200, "").OrderStatus == "CONFIRMED"
		})
		near := CheckStock(t, sale.Pool, "near", product, 5)
		next := CheckStock(t, sale.Pool, "next", product, 5)
		if near.Sold != 0 || near.Available != 5 || next.Sold != 2 {
			t.Fatalf("unexpected stock: %+v %+v", near, next)
		}
	})

	t.Run("a bound Reservation is not moved", func(t *testing.T) {
		const product = "bind-first"
		user, id := hold(t, product)
		// Row lock waiters are served in turn, so checkout binds first.
		release := lockInTx(t, sale.Pool, `SELECT 1 FROM inventory.reservations WHERE id = $1 FOR UPDATE`, id)
		checkout := checkoutLater(t, user.Token, id)
		waitForBlocked(t, sale.Pool, "LockReservationByID", 1)
		moved := revalidateLater(t, gw, user.Token, awayBody)
		waitForBlocked(t, sale.Pool, "LockOwnedReservation", 1)
		release()
		if res := <-checkout; res.Status != 200 {
			t.Fatalf("checkout: %d %s", res.Status, res.Body)
		}
		wantLines(t, <-moved, "bind-first UNCHANGED near")
		near := CheckStock(t, sale.Pool, "near", product, 5)
		next := CheckStock(t, sale.Pool, "next", product, 5)
		if near.Reserved != 2 || next.Version != 1 {
			t.Fatalf("unexpected stock: %+v %+v", near, next)
		}
	})
}
