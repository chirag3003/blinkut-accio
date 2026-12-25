package integration

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"
)

func reserveBody(storeID, productID string, qty int) string {
	return fmt.Sprintf(`{"store_id":%q,"product_id":%q,"qty":%d}`, storeID, productID, qty)
}

func TestReserve(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL

	t.Run("a Customer reserves at an explicit store", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "milk", 10, 1)
		res := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 4), 200, "")
		if res.Body != `{"reservation_id":"`+res.ReservationID+`"}` {
			t.Fatalf("response differs from the brief: %s", res.Body)
		}
		stock := CheckStock(t, sale.Pool, "s1", "milk", 10)
		if stock.Available != 6 || stock.Reserved != 4 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		evs := StockEvents(t, sale.Pool, "s1", "milk")
		last := evs[len(evs)-1]
		var data events.StockReservedData
		if err := json.Unmarshal(last.Data, &data); err != nil {
			t.Fatal(err)
		}
		if len(evs) != 2 || last.EventType != "StockReserved" || last.AggregateVersion != stock.Version ||
			data.ReservationID.String() != res.ReservationID || data.Qty != 4 || data.AvailableQty != 6 ||
			last.CorrelationID != res.Header.Get("X-Correlation-ID") {
			t.Fatalf("unexpected event: %+v %s", last, last.Data)
		}
	})

	t.Run("shortage is refused without using another store", func(t *testing.T) {
		users := EvalSetup(t, gw, "short", "bread", 2, 1)
		EvalSetup(t, gw, "plenty", "bread", 50, 1)
		Reserve(t, gw, users[0].Token, "", reserveBody("short", "bread", 3), 409, "INSUFFICIENT_STOCK")
		Reserve(t, gw, users[0].Token, "", reserveBody("unknown", "bread", 1), 409, "INSUFFICIENT_STOCK")
		if stock := CheckStock(t, sale.Pool, "short", "bread", 2); stock.Available != 2 || stock.Version != 1 {
			t.Fatalf("shortage changed stock: %+v", stock)
		}
		if stock := CheckStock(t, sale.Pool, "plenty", "bread", 50); stock.Available != 50 {
			t.Fatalf("another store was used: %+v", stock)
		}
		// A refused request leaves no hold behind.
		Reserve(t, gw, users[0].Token, "", reserveBody("short", "bread", 2), 200, "")
	})

	t.Run("invalid requests are refused", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "valid", 5, 1)
		for _, body := range []string{
			`{`, `null`, `{}`,
			`{"product_id":"valid","qty":1}`,
			`{"store_id":"s1","qty":1}`,
			`{"store_id":" ","product_id":"valid","qty":1}`,
			`{"store_id":"s1\u0000","product_id":"valid","qty":1}`,
			`{"store_id":"s1","product_id":"valid"}`,
			`{"store_id":"s1","product_id":"valid","qty":0}`,
			`{"store_id":"s1","product_id":"valid","qty":-1}`,
			`{"store_id":"s1","product_id":"valid","qty":1.5}`,
			`{"store_id":"s1","product_id":"valid","qty":1,"unit_price":1}`,
			`{"store_id":"s1","latitude":12.9,"longitude":77.5,"product_id":"valid","qty":1}`,
			`{"store_id":"s1","latitude":12.9,"product_id":"valid","qty":1}`,
			`{"latitude":12.9,"product_id":"valid","qty":1}`,
			`{"store_id":"s1","latitude":null,"product_id":"valid","qty":1}`,
			`{"store_id":"s1","longitude":null,"product_id":"valid","qty":1}`,
			`{"store_id":null,"latitude":12.9,"longitude":77.5,"product_id":"valid","qty":1}`,
			`{"store_id":"s1","product_id":"valid","qty":1,"price_version":null}`,
		} {
			Reserve(t, gw, users[0].Token, "", body, 400, "INVALID_REQUEST")
		}
		Reserve(t, gw, users[0].Token, strings.Repeat("k", 256), reserveBody("s1", "valid", 1), 400, "INVALID_REQUEST")
		Reserve(t, gw, "", "", reserveBody("s1", "valid", 1), 401, "UNAUTHORIZED")
		if stock := CheckStock(t, sale.Pool, "s1", "valid", 5); stock.Version != 1 {
			t.Fatalf("invalid request changed stock: %+v", stock)
		}
	})

	t.Run("repeating a request returns the same Reservation", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "last", 3, 2)
		EvalSetup(t, gw, "s2", "last", 3, 1)
		first := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "last", 3), 200, "")
		before := reservationDeadline(t, sale, first.ReservationID)
		// No units are left, but the hold already exists.
		if again := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "last", 3), 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		if after := reservationDeadline(t, sale, first.ReservationID); !after.Equal(before) {
			t.Fatalf("deadline moved from %s to %s", before, after)
		}
		Reserve(t, gw, users[0].Token, "", reserveBody("s1", "last", 2), 409, "RESERVATION_CONFLICT")
		Reserve(t, gw, users[0].Token, "", reserveBody("s2", "last", 3), 409, "RESERVATION_CONFLICT")
		Reserve(t, gw, users[1].Token, "", reserveBody("s1", "last", 1), 409, "INSUFFICIENT_STOCK")
		if stock := CheckStock(t, sale.Pool, "s1", "last", 3); stock.Reserved != 3 || stock.Version != 2 {
			t.Fatalf("retry changed stock: %+v", stock)
		}
		if n := len(StockEvents(t, sale.Pool, "s1", "last")); n != 2 {
			t.Fatalf("want one StockInitialized and one StockReserved, got %d events", n)
		}
	})

	t.Run("an Idempotency-Key replays the original result", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "keyed", 10, 2)
		a, b := users[0].Token, users[1].Token
		first := Reserve(t, gw, a, "key-1", reserveBody("s1", "keyed", 2), 200, "")
		if again := Reserve(t, gw, a, "key-1", `{"qty":2, "product_id":"keyed", "store_id":"s1"}`, 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		for _, body := range []string{
			reserveBody("s1", "keyed", 3), reserveBody("s2", "keyed", 2), reserveBody("s1", "other", 2),
			`{"store_id":"s1","product_id":"keyed","qty":2,"price_version":1}`,
		} {
			Reserve(t, gw, a, "key-1", body, 409, "IDEMPOTENCY_CONFLICT")
		}
		// Another Customer's identical key is unrelated.
		if other := Reserve(t, gw, b, "key-1", reserveBody("s1", "keyed", 3), 200, ""); other.ReservationID == first.ReservationID {
			t.Fatal("key leaked across Customers")
		}
		// A new key on the same hold maps to it.
		if again := Reserve(t, gw, a, "key-2", reserveBody("s1", "keyed", 2), 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		Reserve(t, gw, a, "key-2", reserveBody("s1", "keyed", 1), 409, "IDEMPOTENCY_CONFLICT")
		// Only a success retains the key.
		Reserve(t, gw, a, "key-3", reserveBody("s1", "keyed", 9), 409, "RESERVATION_CONFLICT")
		Reserve(t, gw, a, "key-3", reserveBody("s1", "keyed", 2), 200, "")
		if stock := CheckStock(t, sale.Pool, "s1", "keyed", 10); stock.Reserved != 5 || stock.Version != 3 {
			t.Fatalf("unexpected stock: %+v", stock)
		}

		var hours float64
		if err := sale.Pool.QueryRow(t.Context(), `SELECT extract(epoch FROM expires_at - created_at) / 3600 FROM inventory.idempotency_keys
			WHERE user_id = $1 AND key = 'key-1'`, users[0].ID).Scan(&hours); err != nil || hours != 24 {
			t.Fatalf("key kept for %v hours: %v", hours, err)
		}
	})

	t.Run("the observed price version must match", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "priced", 10, 4)
		setProduct := func(set string) {
			t.Helper()
			if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.product_projection SET `+set+` WHERE product_id = 'priced'`); err != nil {
				t.Fatal(err)
			}
		}
		withVersion := func(v int) string {
			return fmt.Sprintf(`{"store_id":"s1","product_id":"priced","qty":1,"price_version":%d}`, v)
		}
		setProduct("version = 4, selling_price = 3000")
		Reserve(t, gw, users[0].Token, "", withVersion(3), 409, "PRICE_CHANGED")
		if res := Reserve(t, gw, users[0].Token, "", withVersion(5), 503, "PRICE_SYNC_PENDING"); res.Header.Get("Retry-After") != "1" {
			t.Fatalf("Retry-After: %q", res.Header.Get("Retry-After"))
		}
		setProduct("is_active = FALSE")
		Reserve(t, gw, users[0].Token, "", withVersion(4), 409, "PRODUCT_INACTIVE")
		Reserve(t, gw, users[0].Token, "", reserveBody("s1", "priced", 1), 409, "PRODUCT_INACTIVE")
		if stock := CheckStock(t, sale.Pool, "s1", "priced", 10); stock.Version != 1 {
			t.Fatalf("a refused price changed stock: %+v", stock)
		}
		if _, err := sale.Pool.Exec(t.Context(), `DELETE FROM inventory.product_projection WHERE product_id = 'priced'`); err != nil {
			t.Fatal(err)
		}
		Reserve(t, gw, users[0].Token, "", reserveBody("s1", "priced", 1), 503, "PRICE_SYNC_PENDING")

		EvalSetup(t, gw, "s1", "priced", 10, 1)
		setProduct("version = 4, selling_price = 3000")
		first := Reserve(t, gw, users[0].Token, "", withVersion(4), 200, "")
		setProduct("version = 5, selling_price = 3500")
		second := Reserve(t, gw, users[1].Token, "", reserveBody("s1", "priced", 1), 200, "")
		// An existing hold keeps its price, so its retry is not re-priced.
		if again := Reserve(t, gw, users[0].Token, "", withVersion(4), 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		for id, want := range map[string][3]float64{first.ReservationID: {3000, 4, 300}, second.ReservationID: {3500, 5, 300}} {
			var got [3]float64
			if err := sale.Pool.QueryRow(t.Context(), `SELECT unit_price, price_version, extract(epoch FROM expires_at - created_at)
				FROM inventory.reservations WHERE id = $1`, id).Scan(&got[0], &got[1], &got[2]); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("price, version, seconds to live: want %v, got %v", want, got)
			}
		}
	})
}

func reservationDeadline(t *testing.T, sale *Sale, id string) (deadline time.Time) {
	t.Helper()
	if err := sale.Pool.QueryRow(t.Context(), `SELECT expires_at FROM inventory.reservations WHERE id = $1`, id).Scan(&deadline); err != nil {
		t.Fatal(err)
	}
	return deadline
}
