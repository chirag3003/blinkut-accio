package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestExpiry(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	// The sweepers stay idle at first, so only requests can expire a hold.
	sale := StartSale(t, s, 2, "EXPIRY_SWEEP_INTERVAL=1h")
	gw := sale.Gateways[0].URL
	restart := func(t *testing.T, env ...string) {
		t.Helper()
		for i := range sale.Inventories {
			sale.Inventories[i].Restart(t, env...)
			sale.Gateways[i].Restart(t) // Its pooled connections died with the old process.
		}
	}

	t.Run("a fresh reserve expires an overdue hold, which its retained key never replaces", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "lazy", 5, 1)[0]
		body := reserveBody("s1", "lazy", 2)
		first := Reserve(t, gw, user.Token, "lazy-key", body, 200, "")
		makeOverdue(t, sale, first.ReservationID)
		second := Reserve(t, gw, user.Token, "", body, 200, "")
		if second.ReservationID == first.ReservationID {
			t.Fatal("an overdue hold was reused")
		}
		if stock := CheckStock(t, sale.Pool, "s1", "lazy", 5); stock.Reserved != 2 || stock.Version != 4 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		wantExpired(t, sale, "s1", "lazy", first.ReservationID)

		makeOverdue(t, sale, second.ReservationID)
		if again := Reserve(t, gw, user.Token, "lazy-key", body, 200, ""); again.Body != first.Body {
			t.Fatalf("want %s, got %s", first.Body, again.Body)
		}
		if stock := CheckStock(t, sale.Pool, "s1", "lazy", 5); stock.Version != 4 {
			t.Fatalf("a replay changed stock: %+v", stock)
		}
	})

	t.Run("the overdue hold expires even if its replacement fails", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "failed", 5, 1)[0]
		first := Reserve(t, gw, user.Token, "", reserveBody("s1", "failed", 2), 200, "")
		makeOverdue(t, sale, first.ReservationID)
		Reserve(t, gw, user.Token, "", reserveBody("s1", "failed", 9), 409, "INSUFFICIENT_STOCK")
		if stock := CheckStock(t, sale.Pool, "s1", "failed", 5); stock.Available != 5 || stock.Reserved != 0 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		wantExpired(t, sale, "s1", "failed", first.ReservationID)
	})

	t.Run("a pending payment is overdue only at its payment deadline", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "pending", 5, 1)[0]
		body := reserveBody("s1", "pending", 1)
		first := Reserve(t, gw, user.Token, "", body, 200, "")
		makePending(t, sale, first.ReservationID, time.Hour)
		Reserve(t, gw, user.Token, "", body, 409, "RESERVATION_CONFLICT")
		makePending(t, sale, first.ReservationID, -time.Second)
		if second := Reserve(t, gw, user.Token, "", body, 200, ""); second.ReservationID == first.ReservationID {
			t.Fatal("an overdue hold was reused")
		}
		CheckStock(t, sale.Pool, "s1", "pending", 5)
		wantExpired(t, sale, "s1", "pending", first.ReservationID)
	})

	t.Run("a sweeper skips the hold a request is expiring", func(t *testing.T) {
		user := EvalSetup(t, gw, "s1", "owned", 5, 1)[0]
		other := EvalSetup(t, gw, "s1", "bystander", 5, 1)[0]
		body := reserveBody("s1", "owned", 1)
		first := Reserve(t, gw, user.Token, "", body, 200, "")
		bystander := Reserve(t, gw, other.Token, "", reserveBody("s1", "bystander", 1), 200, "")
		makeOverdue(t, sale, first.ReservationID)
		release := lockStock(t, sale, "s1", "owned")

		var wg sync.WaitGroup
		var res ReserveResult
		wg.Go(func() {
			var err error
			if res, err = TryReserve(t.Context(), gw, user.Token, "", body); err != nil {
				t.Errorf("reserve: %v", err)
			}
		})
		// The request has ended the hold and now waits for the stock row.
		waitForBlocked(t, sale.Pool, "ReturnStock", 1)
		sale.Inventories[1].Restart(t, "EXPIRY_SWEEP_INTERVAL=50ms")
		makeOverdue(t, sale, bystander.ReservationID)
		// The sweeper has passed over the owned hold to reach this one.
		waitForStatus(t, sale, bystander.ReservationID, "EXPIRED")
		release()
		wg.Wait()
		if res.Status != 200 || res.ReservationID == first.ReservationID {
			t.Fatalf("want a new hold, got %d %s", res.Status, res.Body)
		}
		CheckStock(t, sale.Pool, "s1", "owned", 5)
		wantExpired(t, sale, "s1", "owned", first.ReservationID)
	})

	restart(t, "RESERVATION_TTL=1s", "EXPIRY_SWEEP_INTERVAL=50ms")

	t.Run("the sweeper returns units at the deadline, without waiting for a locked hold", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "swept", 5, 5)
		held, err := sale.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { held.Rollback(context.Background()) })
		var ids []string
		for i, user := range users {
			ids = append(ids, Reserve(t, gw, user.Token, "", reserveBody("s1", "swept", 1), 200, "").ReservationID)
			if i == 0 { // Lock the first hold before it falls due.
				if _, err := held.Exec(t.Context(), `SELECT 1 FROM inventory.reservations WHERE id = $1 FOR UPDATE`, ids[0]); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, id := range ids[1:] {
			waitForStatus(t, sale, id, "EXPIRED")
		}
		if stock := CheckStock(t, sale.Pool, "s1", "swept", 5); stock.Available != 4 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		if err := held.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitForStatus(t, sale, ids[0], "EXPIRED")
		if stock := CheckStock(t, sale.Pool, "s1", "swept", 5); stock.Available != 5 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		wantExpired(t, sale, "s1", "swept", ids...)
		var early int
		if err := sale.Pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.reservations
			WHERE product_id = 'swept' AND updated_at < expires_at`).Scan(&early); err != nil || early != 0 {
			t.Fatalf("%d holds expired before their deadline: %v", early, err)
		}
	})

	t.Run("no units from an earlier run return after repeated setup", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "runs", 50, 600)
		done := make(chan struct{})
		go func() {
			defer close(done)
			reserveAll(t, len(users), 20, func(ctx context.Context, i int) (ReserveResult, error) {
				res, err := TryReserve(ctx, sale.Gateways[i%2].URL, users[i].Token, "", reserveBody("s1", "runs", 1))
				if err == nil && res.Status != 200 && res.Code != "INSUFFICIENT_STOCK" {
					err = fmt.Errorf("%d %s", res.Status, res.Body)
				}
				return res, err
			})
		}()
		for range 10 {
			EvalSetup(t, gw, "s1", "runs", 50, 1)
		}
		<-done
		Eventually(t, 10*time.Second, func() bool { return liveHolds(t, sale, "runs") == 0 })
		if stock := CheckStock(t, sale.Pool, "s1", "runs", 50); stock.Available != 50 || stock.Total != 50 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		StockEvents(t, sale.Pool, "s1", "runs")
	})

	restart(t, "RESERVATION_TTL=5m")

	t.Run("sweepers and requests expire each hold exactly once", func(t *testing.T) {
		const n = 600 // More than one batch.
		users := EvalSetup(t, gw, "s1", "once", n, n)
		send := func(ctx context.Context, i int) (ReserveResult, error) {
			return TryReserve(ctx, sale.Gateways[i%2].URL, users[i].Token, "", reserveBody("s1", "once", 1))
		}
		var first []string
		for _, res := range reserveAll(t, n, 50, send) {
			first = append(first, res.ReservationID)
		}
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.reservations
			SET expires_at = now() - interval '1 second' WHERE product_id = 'once'`); err != nil {
			t.Fatal(err)
		}
		for i, res := range reserveAll(t, n, 50, send) {
			if res.Status != 200 || res.ReservationID == first[i] {
				t.Fatalf("request %d: want a new hold, got %d %s", i, res.Status, res.Body)
			}
		}
		if stock := CheckStock(t, sale.Pool, "s1", "once", n); stock.Reserved != n || stock.Version != 1+3*n {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		wantExpired(t, sale, "s1", "once", first...)
	})

	t.Run("the sweeper expires a pending payment at its payment deadline", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "unpaid", 5, 2)
		body := reserveBody("s1", "unpaid", 1)
		late := Reserve(t, gw, users[0].Token, "", body, 200, "").ReservationID
		waiting := Reserve(t, gw, users[1].Token, "", body, 200, "").ReservationID
		makePending(t, sale, waiting, time.Hour)
		makePending(t, sale, late, -time.Second)
		waitForStatus(t, sale, late, "EXPIRED")
		CheckStock(t, sale.Pool, "s1", "unpaid", 5)
		wantExpired(t, sale, "s1", "unpaid", late) // The other is still pending.
		// The sweeper's line is found by the correlation its event carries.
		for _, env := range StockEvents(t, sale.Pool, "s1", "unpaid") {
			if env.EventType == "ReservationExpired" {
				awaitLine(t, sale.Inventories, map[string]any{"message": "reservation expired",
					"reservation_id": late, "correlation_id": env.CorrelationID})
			}
		}
	})

	// A sweeper owns an overdue hold while something else wants to end it. The
	// outcome is the same whichever of them gets the stock row first.
	for _, competitor := range []string{"request", "setup"} {
		t.Run("a "+competitor+" waits for the sweeper that owns a hold", func(t *testing.T) {
			product := "swept-first-" + competitor
			user := EvalSetup(t, gw, "s1", product, 5, 1)[0]
			body := reserveBody("s1", product, 1)
			first := Reserve(t, gw, user.Token, "", body, 200, "")
			release := lockStock(t, sale, "s1", product)
			makeOverdue(t, sale, first.ReservationID)
			waitForBlocked(t, sale.Pool, "ReturnStock", 1)

			var wg sync.WaitGroup
			var res ReserveResult
			blockedOn := "LockLiveReservation"
			if competitor == "setup" {
				blockedOn = "LockLiveReservationsOfStock"
			}
			wg.Go(func() {
				if competitor == "request" {
					var err error
					if res, err = TryReserve(t.Context(), gw, user.Token, "", body); err != nil {
						t.Errorf("reserve: %v", err)
					}
					return
				}
				resp, err := (&http.Client{Timeout: 10 * time.Second}).Post(gw+"/api/eval/setup", "application/json",
					strings.NewReader(`{"store_id":"s1","product_id":"`+product+`","stock":8,"users":1}`))
				if err != nil {
					t.Errorf("setup: %v", err)
					return
				}
				resp.Body.Close()
				if resp.StatusCode != 200 {
					t.Errorf("setup: %s", resp.Status)
				}
			})
			waitForBlocked(t, sale.Pool, blockedOn, 1)
			release()
			wg.Wait()
			if competitor == "request" {
				if res.Status != 200 || res.ReservationID == first.ReservationID {
					t.Fatalf("want a new hold, got %d %s", res.Status, res.Body)
				}
				CheckStock(t, sale.Pool, "s1", product, 5)
			} else if stock := CheckStock(t, sale.Pool, "s1", product, 8); stock.Available != 8 || stock.Total != 8 {
				t.Fatalf("unexpected stock: %+v", stock)
			}
			wantExpired(t, sale, "s1", product, first.ReservationID)
		})
	}
}

// makeOverdue moves a hold's deadline into the past.
func makeOverdue(t *testing.T, sale *Sale, id string) {
	t.Helper()
	if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.reservations
		SET expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

// makePending stands in for checkout: the hold awaits payment, its original
// deadline has passed and the payment deadline is in the given time.
func makePending(t *testing.T, sale *Sale, id string, deadline time.Duration) {
	t.Helper()
	if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.reservations
		SET status = 'PAYMENT_PENDING', expires_at = now() - interval '1 second',
		    payment_deadline = now() + make_interval(secs => $2)
		WHERE id = $1`, id, deadline.Seconds()); err != nil {
		t.Fatal(err)
	}
}

// lockStock holds a stock row until the returned function is called.
func lockStock(t *testing.T, sale *Sale, storeID, productID string) (release func()) {
	t.Helper()
	tx, err := sale.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(context.Background()) })
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM inventory.stocks
		WHERE store_id = $1 AND product_id = $2 FOR NO KEY UPDATE`, storeID, productID); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func waitForStatus(t *testing.T, sale *Sale, id, want string) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		var status string
		err := sale.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, id).Scan(&status)
		return err == nil && status == want
	})
}

func liveHolds(t *testing.T, sale *Sale, productID string) (n int) {
	t.Helper()
	if err := sale.Pool.QueryRow(t.Context(), `SELECT count(*) FROM inventory.reservations
		WHERE product_id = $1 AND status IN ('ACTIVE', 'PAYMENT_PENDING')`, productID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// wantExpired asserts one ReservationExpired event for each of ids and no other.
func wantExpired(t *testing.T, sale *Sale, storeID, productID string, ids ...string) {
	t.Helper()
	var got []string
	for _, env := range StockEvents(t, sale.Pool, storeID, productID) {
		if env.EventType != "ReservationExpired" {
			continue
		}
		var data struct {
			ReservationID uuid.UUID `json:"reservation_id"`
		}
		if err := json.Unmarshal(env.Data, &data); err != nil {
			t.Fatal(err)
		}
		got = append(got, data.ReservationID.String())
	}
	want := slices.Sorted(slices.Values(ids))
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("ReservationExpired for %d holds, want %d: %v", len(got), len(want), got)
	}
}
