package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"blinkut/internal/auth"

	"github.com/google/uuid"
)

// Not parallel: asserts timing between a 500ms reservation TTL and a 2s payment deadline.
func TestPaymentTimeoutAndRaces(t *testing.T) {
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1,
		"MOCK_PAYMENT_PROFILE=timeout",
		"PAYMENT_WORKER_INTERVAL=50ms",
		"PAYMENT_RETRY_BASE=50ms",
	)
	gw := cs.Gateways[0].URL

	restartInventory := func(t *testing.T, env ...string) {
		t.Helper()
		cs.Inventory.Restart(t, env...)
		cs.Gateways[0].Restart(t)
	}

	t.Run("unresolved timeout payment keeps reservation past original deadline until payment deadline", func(t *testing.T) {
		restartInventory(t, "RESERVATION_TTL=500ms", "PAYMENT_DEADLINE_TTL=2s", "EXPIRY_SWEEP_INTERVAL=50ms")

		u := EvalSetup(t, gw, "s1", "timeout-hold", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "timeout-hold", 2), 200, "")
		order := Checkout(t, gw, u.Token, "timeout-k1", checkoutBody(r.ReservationID), 200, "")

		var origExp, payDeadline time.Time
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT expires_at, payment_deadline FROM inventory.reservations WHERE id = $1`, r.ReservationID,
		).Scan(&origExp, &payDeadline); err != nil {
			t.Fatal(err)
		}

		// Wait until after the original 500ms reservation TTL (still well before 2s payment deadline).
		Eventually(t, 3*time.Second, func() bool {
			return time.Now().After(origExp.Add(150 * time.Millisecond))
		})
		// Reservation MUST still be PAYMENT_PENDING and order MUST still be PENDING.
		var midStatus string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&midStatus); err != nil {
			t.Fatal(err)
		}
		if midStatus != "PAYMENT_PENDING" {
			t.Fatalf("reservation expired at original TTL instead of payment deadline: status=%s", midStatus)
		}
		if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "PENDING" {
			t.Fatalf("order changed before payment deadline: %s", o.Body)
		}

		// After payment_deadline passes, reservation expires once and attempt becomes TIMED_OUT.
		Eventually(t, 6*time.Second, func() bool {
			o := GetOrder(t, gw, u.Token, order.ID, 200, "")
			return o.OrderStatus == "EXPIRED" && o.PaymentStatus == "TIMED_OUT" && o.RefundStatus == "NONE"
		})
		if time.Now().Before(payDeadline) {
			t.Fatal("order timed out before payment_deadline")
		}

		var finalRes string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&finalRes); err != nil {
			t.Fatal(err)
		}
		if finalRes != "EXPIRED" {
			t.Fatalf("want reservation EXPIRED, got %s", finalRes)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "timeout-hold", 5); stock.Available != 5 || stock.Reserved != 0 || stock.Sold != 0 || stock.Version != 3 {
			t.Fatalf("unexpected stock after timeout: %+v", stock)
		}
		sevs := StockEvents(t, cs.Pool, "s1", "timeout-hold")
		if len(sevs) != 3 || sevs[2].EventType != "ReservationExpired" {
			t.Fatalf("unexpected stock events: %+v", sevs)
		}
		// Timeout writes OrderExpired once and no PaymentFailed.
		oevs := OrderEvents(t, cs.Pool, order.ID)
		if len(oevs) != 2 || oevs[0].EventType != "OrderCreated" || oevs[1].EventType != "OrderExpired" {
			t.Fatalf("unexpected order events on timeout: %+v", oevs)
		}

		// A stale payment.failed arriving after TIMED_OUT changes nothing.
		staleFail := manualPaymentEvent(t, cs, order.ID, "payment.failed")
		postWebhook(t, gw, staleFail, "application/json", signature(staleFail, webhookSecret, time.Now()), 200)
		Eventually(t, 3*time.Second, func() bool {
			var status string
			err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM checkout.webhook_inbox WHERE order_id = $1`, order.ID).Scan(&status)
			return err == nil && status == "PROCESSED"
		})
		if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "EXPIRED" || o.PaymentStatus != "TIMED_OUT" {
			t.Fatalf("stale failure altered timed-out order: %s", o.Body)
		}
		if len(OrderEvents(t, cs.Pool, order.ID)) != 2 {
			t.Fatal("stale failure wrote extra order event")
		}
	})

	t.Run("checkout timeout worker expires pending reservation even when inventory sweeper is idle", func(t *testing.T) {
		restartInventory(t, "RESERVATION_TTL=5m", "PAYMENT_DEADLINE_TTL=10m", "EXPIRY_SWEEP_INTERVAL=1h")

		u := EvalSetup(t, gw, "s1", "timeout-nosweep", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "timeout-nosweep", 2), 200, "")
		order := Checkout(t, gw, u.Token, "nosweep-k1", checkoutBody(r.ReservationID), 200, "")

		// Push payment_deadline into the past on both Inventory and Checkout.
		past := time.Now().UTC().Add(-2 * time.Second)
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET payment_deadline = $2 WHERE id = $1`, r.ReservationID, past); err != nil {
			t.Fatal(err)
		}
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE checkout.payment_attempts SET payment_deadline = $2 WHERE order_id = $1`, order.ID, past); err != nil {
			t.Fatal(err)
		}

		Eventually(t, 6*time.Second, func() bool {
			o := GetOrder(t, gw, u.Token, order.ID, 200, "")
			return o.OrderStatus == "EXPIRED" && o.PaymentStatus == "TIMED_OUT"
		})
		if stock := CheckStock(t, cs.Pool, "s1", "timeout-nosweep", 5); stock.Available != 5 || stock.Reserved != 0 || stock.Sold != 0 || stock.Version != 3 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		if oevs := OrderEvents(t, cs.Pool, order.ID); len(oevs) != 2 || oevs[1].EventType != "OrderExpired" {
			t.Fatalf("unexpected order events: %+v", oevs)
		}
	})

	t.Run("duplicate and stale failures never undo capture and older attempts cannot touch newer ones", func(t *testing.T) {
		cs.Checkouts[0].Restart(t, "MOCK_PAYMENT_PROFILE=manual")
		cs.Gateways[0].Restart(t)

		u := EvalSetup(t, gw, "s1", "guards", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "guards", 2), 200, "")
		order := Checkout(t, gw, u.Token, "guard-k1", checkoutBody(r.ReservationID), 200, "")

		var a1ID, p1ID string
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT id::text, provider_payment_id FROM checkout.payment_attempts WHERE order_id = $1`, order.ID,
		).Scan(&a1ID, &p1ID); err != nil {
			t.Fatal(err)
		}

		// Deliver two distinct payment.failed events for Attempt 1.
		f1 := manualPaymentEvent(t, cs, order.ID, "payment.failed")
		postWebhook(t, gw, f1, "application/json", signature(f1, webhookSecret, time.Now()), 200)
		Eventually(t, 6*time.Second, func() bool {
			return GetOrder(t, gw, u.Token, order.ID, 200, "").OrderStatus == "PAYMENT_FAILED"
		})
		f2 := buildPaymentEvent(order.ID, p1ID, a1ID, 20000, "payment.failed")
		postWebhook(t, gw, f2, "application/json", signature(f2, webhookSecret, time.Now()), 200)
		Eventually(t, 4*time.Second, func() bool {
			var processed int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.webhook_inbox WHERE order_id = $1 AND status = 'PROCESSED'`, order.ID).Scan(&processed)
			return err == nil && processed == 2
		})
		if oevs := OrderEvents(t, cs.Pool, order.ID); len(oevs) != 2 {
			t.Fatalf("duplicate failure emitted extra event: %+v", oevs)
		}

		// Older failed Attempt 1 cannot rebind the restored ACTIVE reservation.
		callInventoryBind(t, cs.Inventory.URL, r.ReservationID, u.ID, order.ID, a1ID, http.StatusConflict)

		// Start Attempt 2 on the same order.
		Checkout(t, gw, u.Token, "guard-k2", checkoutBody(r.ReservationID), 200, "")

		// Older Attempt 1 cannot confirm, fail/release, expire, or rebind Attempt 2's reservation.
		confirmReservation(t, cs.Inventory.URL, r.ReservationID, order.ID, a1ID, http.StatusConflict)
		callInventoryAction(t, cs.Inventory.URL, r.ReservationID, "fail", order.ID, a1ID, http.StatusConflict)
		callInventoryAction(t, cs.Inventory.URL, r.ReservationID, "expire", order.ID, a1ID, http.StatusConflict)
		callInventoryBind(t, cs.Inventory.URL, r.ReservationID, u.ID, order.ID, a1ID, http.StatusConflict)

		// Stale failure webhook for Attempt 1 while Attempt 2 is PENDING changes nothing.
		f3 := buildPaymentEvent(order.ID, p1ID, a1ID, 20000, "payment.failed")
		postWebhook(t, gw, f3, "application/json", signature(f3, webhookSecret, time.Now()), 200)
		Eventually(t, 4*time.Second, func() bool {
			var processed int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.webhook_inbox WHERE order_id = $1 AND status = 'PROCESSED'`, order.ID).Scan(&processed)
			return err == nil && processed == 3
		})
		if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "PENDING" {
			t.Fatalf("stale A1 failure disrupted A2: %s", o.Body)
		}

		// Succeed Attempt 2, then send a stale payment.failed for Attempt 2: capture is never undone.
		var a2ID, p2ID string
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT id::text, provider_payment_id FROM checkout.payment_attempts WHERE order_id = $1 AND attempt_number = 2`, order.ID,
		).Scan(&a2ID, &p2ID); err != nil {
			t.Fatal(err)
		}
		succ := buildPaymentEvent(order.ID, p2ID, a2ID, 20000, "payment.succeeded")
		postWebhook(t, gw, succ, "application/json", signature(succ, webhookSecret, time.Now()), 200)
		Eventually(t, 6*time.Second, func() bool {
			return GetOrder(t, gw, u.Token, order.ID, 200, "").OrderStatus == "CONFIRMED"
		})

		lateFail := buildPaymentEvent(order.ID, p2ID, a2ID, 20000, "payment.failed")
		postWebhook(t, gw, lateFail, "application/json", signature(lateFail, webhookSecret, time.Now()), 200)
		Eventually(t, 4*time.Second, func() bool {
			var processed int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.webhook_inbox WHERE order_id = $1 AND status = 'PROCESSED'`, order.ID).Scan(&processed)
			return err == nil && processed == 5
		})
		if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "CONFIRMED" || o.PaymentStatus != "SUCCEEDED" {
			t.Fatalf("late failure undid confirmation: %s", o.Body)
		}
		if oevs := OrderEvents(t, cs.Pool, order.ID); len(oevs) != 3 || oevs[2].EventType != "OrderConfirmed" {
			t.Fatalf("unexpected order events: %+v", oevs)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "guards", 5); stock.Available != 3 || stock.Reserved != 0 || stock.Sold != 2 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})

	t.Run("success racing the payment deadline has exactly one terminal outcome in Inventory", func(t *testing.T) {
		// Case 1: Expiry wins the reservation lock after payment_deadline while confirmation is racing.
		t.Run("expiry wins before confirm", func(t *testing.T) {
			restartInventory(t, "RESERVATION_TTL=5m", "PAYMENT_DEADLINE_TTL=10m", "EXPIRY_SWEEP_INTERVAL=50ms")
			u := EvalSetup(t, gw, "s1", "race-exp-wins", 5, 1)[0]
			r := Reserve(t, gw, u.Token, "", reserveBody("s1", "race-exp-wins", 2), 200, "")
			order := Checkout(t, gw, u.Token, "race-exp-k1", checkoutBody(r.ReservationID), 200, "")

			// Hold the stock row lock so the sweeper transitions PAYMENT_PENDING -> EXPIRED
			// and blocks on ReturnStock while holding the reservation row lock.
			stockTx, err := cs.Pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer stockTx.Rollback(context.Background())
			if _, err := stockTx.Exec(t.Context(), `
				SELECT 1 FROM inventory.stocks WHERE store_id = 's1' AND product_id = 'race-exp-wins' FOR NO KEY UPDATE`); err != nil {
				t.Fatal(err)
			}

			// Expire payment_deadline in Inventory so the sweeper claims the reservation.
			if _, err := cs.Pool.Exec(t.Context(), `
				UPDATE inventory.reservations SET payment_deadline = now() - interval '1 second' WHERE id = $1`, r.ReservationID); err != nil {
				t.Fatal(err)
			}
			Eventually(t, 5*time.Second, func() bool {
				var waiting int
				err := cs.Pool.QueryRow(t.Context(), `
					SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND query LIKE '%ReturnStock%' AND pid <> pg_backend_pid()`).Scan(&waiting)
				return err == nil && waiting == 1
			})

			// Now send payment.succeeded so Checkout's /confirm races in and waits behind the sweeper's reservation lock.
			succ := manualPaymentEvent(t, cs, order.ID, "payment.succeeded")
			postWebhook(t, gw, succ, "application/json", signature(succ, webhookSecret, time.Now()), 200)
			Eventually(t, 5*time.Second, func() bool {
				var waiting int
				err := cs.Pool.QueryRow(t.Context(), `
					SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND query LIKE '%LockReservationByID%' AND pid <> pg_backend_pid()`).Scan(&waiting)
				return err == nil && waiting == 1
			})

			// Release the stock lock: sweeper finishes EXPIRED, then /confirm unblocks and sees EXPIRED.
			if err := stockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			Eventually(t, 5*time.Second, func() bool {
				var status string
				err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&status)
				return err == nil && status == "EXPIRED"
			})
			Eventually(t, 5*time.Second, func() bool {
				return bytes.Contains(cs.Checkouts[0].Logs(t), []byte(`"reason":"RESERVATION_EXPIRED"`))
			})

			if stock := CheckStock(t, cs.Pool, "s1", "race-exp-wins", 5); stock.Available != 5 || stock.Reserved != 0 || stock.Sold != 0 {
				t.Fatalf("unexpected stock when expiry won: %+v", stock)
			}
			sevs := StockEvents(t, cs.Pool, "s1", "race-exp-wins")
			if len(sevs) != 3 || sevs[2].EventType != "ReservationExpired" {
				t.Fatalf("expected exactly one terminal ReservationExpired event: %+v", sevs)
			}
		})

		// Case 2: Confirm wins the reservation lock before payment_deadline while expiry is racing.
		t.Run("confirm wins before expiry", func(t *testing.T) {
			restartInventory(t, "RESERVATION_TTL=5m", "PAYMENT_DEADLINE_TTL=10m", "EXPIRY_SWEEP_INTERVAL=1h")
			u := EvalSetup(t, gw, "s1", "race-conf-wins", 5, 1)[0]
			r := Reserve(t, gw, u.Token, "", reserveBody("s1", "race-conf-wins", 2), 200, "")
			order := Checkout(t, gw, u.Token, "race-conf-k1", checkoutBody(r.ReservationID), 200, "")

			var attemptID string
			if err := cs.Pool.QueryRow(t.Context(), `SELECT current_attempt_id::text FROM checkout.orders WHERE id = $1`, order.ID).Scan(&attemptID); err != nil {
				t.Fatal(err)
			}

			// Hold the stock row lock so /confirm transitions PAYMENT_PENDING -> CONFIRMED
			// and blocks on SellReservedStock while holding the reservation lock.
			stockTx, err := cs.Pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer stockTx.Rollback(context.Background())
			if _, err := stockTx.Exec(t.Context(), `
				SELECT 1 FROM inventory.stocks WHERE store_id = 's1' AND product_id = 'race-conf-wins' FOR NO KEY UPDATE`); err != nil {
				t.Fatal(err)
			}

			succ := manualPaymentEvent(t, cs, order.ID, "payment.succeeded")
			postWebhook(t, gw, succ, "application/json", signature(succ, webhookSecret, time.Now()), 200)
			Eventually(t, 5*time.Second, func() bool {
				var waiting int
				err := cs.Pool.QueryRow(t.Context(), `
					SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND query LIKE '%SellReservedStock%' AND pid <> pg_backend_pid()`).Scan(&waiting)
				return err == nil && waiting == 1
			})

			// While /confirm holds the reservation lock, fire /expire concurrently so it blocks on LockReservationByID.
			expireDone := make(chan int, 1)
			go func() {
				expireDone <- doInventoryAction(t.Context(), cs.Inventory.URL, r.ReservationID, "expire", order.ID, attemptID)
			}()
			Eventually(t, 5*time.Second, func() bool {
				var waiting int
				err := cs.Pool.QueryRow(t.Context(), `
					SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND query LIKE '%LockReservationByID%' AND pid <> pg_backend_pid()`).Scan(&waiting)
				return err == nil && waiting == 1
			})

			// Release stock lock: /confirm commits CONFIRMED, then /expire unblocks and gets 409 conflict.
			if err := stockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			if status := <-expireDone; status != http.StatusConflict {
				t.Fatalf("expire after confirm won: want 409, got %d", status)
			}

			Eventually(t, 6*time.Second, func() bool {
				o := GetOrder(t, gw, u.Token, order.ID, 200, "")
				return o.OrderStatus == "CONFIRMED" && o.PaymentStatus == "SUCCEEDED"
			})
			if stock := CheckStock(t, cs.Pool, "s1", "race-conf-wins", 5); stock.Available != 3 || stock.Reserved != 0 || stock.Sold != 2 {
				t.Fatalf("unexpected stock when confirm won: %+v", stock)
			}
			sevs := StockEvents(t, cs.Pool, "s1", "race-conf-wins")
			if len(sevs) != 3 || sevs[2].EventType != "StockConfirmed" {
				t.Fatalf("expected exactly one terminal StockConfirmed event: %+v", sevs)
			}
			oevs := OrderEvents(t, cs.Pool, order.ID)
			if len(oevs) != 2 || oevs[1].EventType != "OrderConfirmed" {
				t.Fatalf("unexpected order events: %+v", oevs)
			}
		})
	})
}

func buildPaymentEvent(orderID, paymentID, attemptID string, amount int64, eventType string) string {
	payload, _ := json.Marshal(map[string]any{
		"event_id":           "evt_" + uuid.NewString(),
		"event_type":         eventType,
		"order_id":           orderID,
		"payment_id":         paymentID,
		"payment_attempt_id": attemptID,
		"amount":             amount,
		"currency":           "INR",
		"occurred_at":        time.Now().UTC().Format(time.RFC3339Nano),
	})
	return string(payload)
}

func doInventoryAction(ctx context.Context, inventoryURL, resID, action, orderID, attemptID string) int {
	body := fmt.Sprintf(`{"order_id":%q,"payment_attempt_id":%q}`, orderID, attemptID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, inventoryURL+"/internal/reservations/"+resID+"/"+action, strings.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	auth.SetInternalHeaders(req, "checkout", DefaultCheckoutSecret)
	resp, err := checkoutClient.Do(req)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func callInventoryAction(t *testing.T, inventoryURL, resID, action, orderID, attemptID string, want int) {
	t.Helper()
	if got := doInventoryAction(t.Context(), inventoryURL, resID, action, orderID, attemptID); got != want {
		t.Fatalf("%s: got %d, want %d", action, got, want)
	}
}
