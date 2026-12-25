package integration

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"blinkut/internal/events"
)

func TestPaymentFailure(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1,
		"MOCK_PAYMENT_PROFILE=failure",
		"MOCK_PAYMENT_MIN_DELAY=50ms",
		"MOCK_PAYMENT_MAX_DELAY=50ms",
		"MOCK_DELIVERY_INTERVAL=20ms",
		"PAYMENT_WORKER_INTERVAL=50ms",
	)
	gw := cs.Gateways[0].URL

	t.Run("failure before original deadline restores reservation to ACTIVE without stock movement", func(t *testing.T) {
		u := EvalSetup(t, gw, "s1", "fail-before", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "fail-before", 2), 200, "")

		var origExpires time.Time
		if err := cs.Pool.QueryRow(t.Context(), `SELECT expires_at FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&origExpires); err != nil {
			t.Fatal(err)
		}

		order := Checkout(t, gw, u.Token, "fail-before-1", checkoutBody(r.ReservationID), 200, "")

		Eventually(t, 8*time.Second, func() bool {
			o := GetOrder(t, gw, u.Token, order.ID, 200, "")
			return o.OrderStatus == "PAYMENT_FAILED" && o.PaymentStatus == "FAILED" && o.RefundStatus == "NONE"
		})

		// Reservation is ACTIVE again with its original expires_at and no payment deadline.
		var resStatus string
		var afterExpires time.Time
		var payDeadline *time.Time
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT status, expires_at, payment_deadline FROM inventory.reservations WHERE id = $1`, r.ReservationID,
		).Scan(&resStatus, &afterExpires, &payDeadline); err != nil {
			t.Fatal(err)
		}
		if resStatus != "ACTIVE" || !afterExpires.UTC().Equal(origExpires.UTC()) || payDeadline != nil {
			t.Fatalf("reservation not cleanly restored: status=%s expires=%s (want %s) deadline=%v", resStatus, afterExpires.UTC(), origExpires.UTC(), payDeadline)
		}

		// No stock movement occurred on reopen: StockInitialized + StockReserved only.
		if stock := CheckStock(t, cs.Pool, "s1", "fail-before", 5); stock.Available != 3 || stock.Reserved != 2 || stock.Sold != 0 || stock.Version != 2 {
			t.Fatalf("unexpected stock after failure before deadline: %+v", stock)
		}
		if sevs := StockEvents(t, cs.Pool, "s1", "fail-before"); len(sevs) != 2 {
			t.Fatalf("unexpected stock events on reopen: %+v", sevs)
		}

		// Outbox has OrderCreated (v1) and PaymentFailed (v2) with retry_eligible=true and original deadline.
		oevs := OrderEvents(t, cs.Pool, order.ID)
		if len(oevs) != 2 || oevs[0].EventType != "OrderCreated" || oevs[1].EventType != "PaymentFailed" || oevs[1].AggregateVersion != 2 {
			t.Fatalf("unexpected order events: %+v", oevs)
		}
		var data events.OrderEventData
		if err := json.Unmarshal(oevs[1].Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.PaymentAttemptID == nil || data.RetryEligible == nil || !*data.RetryEligible || data.ExpiresAt == nil {
			t.Fatalf("PaymentFailed missing fields: %s", oevs[1].Data)
		}
		gotExp, err := time.Parse(time.RFC3339Nano, *data.ExpiresAt)
		if err != nil || !gotExp.UTC().Equal(origExpires.UTC()) {
			t.Fatalf("PaymentFailed expires_at=%q, want %s", *data.ExpiresAt, origExpires.UTC())
		}
	})

	t.Run("failure at or after original deadline expires reservation once and marks order EXPIRED", func(t *testing.T) {
		cs.Checkouts[0].Restart(t, "MOCK_PAYMENT_PROFILE=manual")
		cs.Gateways[0].Restart(t)

		u := EvalSetup(t, gw, "s1", "fail-after", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "fail-after", 2), 200, "")
		order := Checkout(t, gw, u.Token, "fail-after-1", checkoutBody(r.ReservationID), 200, "")

		// Move original reservation expiry into the past while keeping payment_deadline in the future.
		past := time.Now().UTC().Add(-2 * time.Second).Truncate(time.Microsecond)
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET expires_at = $2 WHERE id = $1`, r.ReservationID, past); err != nil {
			t.Fatal(err)
		}
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE checkout.orders SET reservation_expires_at = $2 WHERE id = $1`, order.ID, past); err != nil {
			t.Fatal(err)
		}

		// Deliver signed payment.failed callback.
		body := manualPaymentEvent(t, cs, order.ID, "payment.failed")
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)

		Eventually(t, 8*time.Second, func() bool {
			o := GetOrder(t, gw, u.Token, order.ID, 200, "")
			return o.OrderStatus == "EXPIRED" && o.PaymentStatus == "FAILED" && o.RefundStatus == "NONE"
		})

		// Reservation is EXPIRED and units returned once.
		var resStatus string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&resStatus); err != nil {
			t.Fatal(err)
		}
		if resStatus != "EXPIRED" {
			t.Fatalf("want reservation EXPIRED, got %s", resStatus)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "fail-after", 5); stock.Available != 5 || stock.Reserved != 0 || stock.Sold != 0 || stock.Version != 3 {
			t.Fatalf("unexpected stock after failure past deadline: %+v", stock)
		}
		sevs := StockEvents(t, cs.Pool, "s1", "fail-after")
		if len(sevs) != 3 || sevs[2].EventType != "ReservationExpired" {
			t.Fatalf("unexpected stock events: %+v", sevs)
		}

		// Outbox has OrderCreated (v1), PaymentFailed (v2, retry_eligible=false), and OrderExpired (v3).
		oevs := OrderEvents(t, cs.Pool, order.ID)
		if len(oevs) != 3 || oevs[1].EventType != "PaymentFailed" || oevs[2].EventType != "OrderExpired" {
			t.Fatalf("unexpected order events: %+v", oevs)
		}
		var data events.OrderEventData
		if err := json.Unmarshal(oevs[1].Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.PaymentAttemptID == nil || data.RetryEligible == nil || *data.RetryEligible || data.ExpiresAt == nil {
			t.Fatalf("PaymentFailed should have retry_eligible=false and expires_at: %s", oevs[1].Data)
		}
	})
}

func manualPaymentEvent(t *testing.T, cs *CheckoutStack, orderID, eventType string) string {
	t.Helper()
	var attempt, payment string
	var amount int64
	if err := cs.Pool.QueryRow(t.Context(), `
		SELECT a.id::text, a.provider_payment_id, a.amount
		FROM checkout.orders o
		JOIN checkout.payment_attempts a ON a.id = o.current_attempt_id
		WHERE o.id = $1`, orderID,
	).Scan(&attempt, &payment, &amount); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]any{
		"event_id":           "evt_" + time.Now().Format("20060102150405.000000000") + "_" + attempt[:8],
		"event_type":         eventType,
		"order_id":           orderID,
		"payment_id":         payment,
		"payment_attempt_id": attempt,
		"amount":             amount,
		"currency":           "INR",
		"occurred_at":        time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

func TestPaymentRetry(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 2,
		"MOCK_PAYMENT_PROFILE=manual",
		"PAYMENT_WORKER_INTERVAL=50ms",
	)
	gw0, gw1 := cs.Gateways[0].URL, cs.Gateways[1].URL

	failOrder := func(t *testing.T, u EvalUser, orderID string) {
		t.Helper()
		body := manualPaymentEvent(t, cs, orderID, "payment.failed")
		postWebhook(t, gw0, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
		Eventually(t, 8*time.Second, func() bool {
			o := GetOrder(t, gw0, u.Token, orderID, 200, "")
			return o.OrderStatus == "PAYMENT_FAILED" && o.PaymentStatus == "FAILED"
		})
	}

	t.Run("new key after failure creates new attempt with fresh snapshot while keeping earlier attempt unchanged", func(t *testing.T) {
		u := EvalSetup(t, gw0, "s1", "retry-fresh", 5, 1)[0]
		r := Reserve(t, gw0, u.Token, "", reserveBody("s1", "retry-fresh", 2), 200, "")

		first := Checkout(t, gw0, u.Token, "retry-k1", checkoutBody(r.ReservationID), 200, "")
		failOrder(t, u, first.ID)

		// Reusing earlier key returns current status (PAYMENT_FAILED) without starting a payment.
		if replay := Checkout(t, gw1, u.Token, "retry-k1", checkoutBody(r.ReservationID), 200, ""); replay.ID != first.ID || replay.Order != "PAYMENT_FAILED" {
			t.Fatalf("earlier key on PAYMENT_FAILED: want %s PAYMENT_FAILED, got %s", first.ID, replay.Body)
		}

		// Simulate an allowed quantity increase (2 -> 3) on the restored ACTIVE reservation.
		tx, err := cs.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(), `UPDATE inventory.reservations SET qty = 3 WHERE id = $1 AND status = 'ACTIVE'`, r.ReservationID); err != nil {
			tx.Rollback(t.Context())
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(), `UPDATE inventory.stocks SET available = available - 1, reserved = reserved + 1 WHERE store_id = 's1' AND product_id = 'retry-fresh'`); err != nil {
			tx.Rollback(t.Context())
			t.Fatal(err)
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}

		// New key starts Attempt 2 on the SAME order with a fresh snapshot.
		second := Checkout(t, gw1, u.Token, "retry-k2", checkoutBody(r.ReservationID), 200, "")
		if second.ID != first.ID || second.Order != "PENDING" {
			t.Fatalf("retry checkout: want %s PENDING, got %s", first.ID, second.Body)
		}

		// Verify two attempts exist: Attempt 1 keeps qty=2/amount=20000, Attempt 2 has qty=3/amount=30000.
		rows, err := cs.Pool.Query(t.Context(), `
			SELECT attempt_number, id::text, qty, amount, payment_status
			FROM checkout.payment_attempts WHERE order_id = $1 ORDER BY attempt_number`, first.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		type att struct {
			num        int
			id, status string
			qty, amt   int64
		}
		var atts []att
		for rows.Next() {
			var a att
			if err := rows.Scan(&a.num, &a.id, &a.qty, &a.amt, &a.status); err != nil {
				t.Fatal(err)
			}
			atts = append(atts, a)
		}
		if len(atts) != 2 ||
			atts[0].num != 1 || atts[0].qty != 2 || atts[0].amt != 20000 || atts[0].status != "FAILED" ||
			atts[1].num != 2 || atts[1].qty != 3 || atts[1].amt != 30000 || atts[1].status != "PENDING" {
			t.Fatalf("unexpected attempts: %+v", atts)
		}

		var sagaCount int
		if err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.sagas WHERE order_id = $1`, first.ID).Scan(&sagaCount); err != nil || sagaCount != 2 {
			t.Fatalf("want 2 sagas, got %d (err=%v)", sagaCount, err)
		}

		// Reusing earlier key retry-k1 returns current status (PENDING) without starting a 3rd attempt.
		if replay := Checkout(t, gw0, u.Token, "retry-k1", checkoutBody(r.ReservationID), 200, ""); replay.ID != first.ID || replay.Order != "PENDING" {
			t.Fatalf("earlier key during retry: want PENDING, got %s", replay.Body)
		}

		// Polled order reflects Attempt 2's fresh snapshot.
		ord := GetOrder(t, gw0, u.Token, first.ID, 200, "")
		if ord.Qty == nil || *ord.Qty != 3 || ord.Amount == nil || *ord.Amount != 30000 || ord.PaymentStatus != "PENDING" {
			t.Fatalf("unexpected polled order on retry: %s", ord.Body)
		}

		// Succeed Attempt 2 and verify CONFIRMED with Attempt 2's snapshot and 3 units sold.
		succ := manualPaymentEvent(t, cs, first.ID, "payment.succeeded")
		postWebhook(t, gw0, succ, "application/json", signature(succ, webhookSecret, time.Now()), 200)
		Eventually(t, 8*time.Second, func() bool {
			o := GetOrder(t, gw0, u.Token, first.ID, 200, "")
			return o.OrderStatus == "CONFIRMED" && o.PaymentStatus == "SUCCEEDED" && o.ConfirmedAt != nil
		})

		// Reusing either earlier key returns CONFIRMED without starting a payment.
		for _, k := range []string{"retry-k1", "retry-k2"} {
			if r := Checkout(t, gw1, u.Token, k, checkoutBody(r.ReservationID), 200, ""); r.ID != first.ID || r.Order != "CONFIRMED" {
				t.Fatalf("key %s after confirm: got %s", k, r.Body)
			}
		}

		oevs := OrderEvents(t, cs.Pool, first.ID)
		if len(oevs) != 3 || oevs[0].EventType != "OrderCreated" || oevs[1].EventType != "PaymentFailed" || oevs[2].EventType != "OrderConfirmed" {
			t.Fatalf("unexpected order events: %+v", oevs)
		}
		var confData events.OrderEventData
		if err := json.Unmarshal(oevs[2].Data, &confData); err != nil {
			t.Fatal(err)
		}
		if confData.PaymentAttemptID == nil || confData.PaymentAttemptID.String() != atts[1].id || confData.Qty != 3 || confData.Amount != 30000 {
			t.Fatalf("OrderConfirmed data mismatch: %s", oevs[2].Data)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "retry-fresh", 5); stock.Available != 2 || stock.Reserved != 0 || stock.Sold != 3 {
			t.Fatalf("unexpected stock after retry confirmation: %+v", stock)
		}
	})

	t.Run("retry against an expired reservation returns 409 RESERVATION_EXPIRED and writes OrderExpired once", func(t *testing.T) {
		for _, mode := range []string{"overdue_active", "already_expired"} {
			t.Run(mode, func(t *testing.T) {
				prod := "retry-exp-" + mode
				u := EvalSetup(t, gw0, "s1", prod, 5, 1)[0]
				r := Reserve(t, gw0, u.Token, "", reserveBody("s1", prod, 2), 200, "")

				first := Checkout(t, gw0, u.Token, "exp-k1-"+mode, checkoutBody(r.ReservationID), 200, "")
				failOrder(t, u, first.ID)

				if mode == "overdue_active" {
					if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET expires_at = now() - interval '2 seconds' WHERE id = $1`, r.ReservationID); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET status = 'EXPIRED', expires_at = now() - interval '2 seconds' WHERE id = $1`, r.ReservationID); err != nil {
						t.Fatal(err)
					}
				}

				Checkout(t, gw0, u.Token, "exp-k2-"+mode, checkoutBody(r.ReservationID), 409, "RESERVATION_EXPIRED")

				// Hold was never revived.
				var resStatus string
				if err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, r.ReservationID).Scan(&resStatus); err != nil {
					t.Fatal(err)
				}
				if resStatus == "PAYMENT_PENDING" {
					t.Fatalf("expired reservation was revived to PAYMENT_PENDING")
				}

				// Order is now EXPIRED with Attempt 1 still shown and OrderExpired written once.
				ord := GetOrder(t, gw0, u.Token, first.ID, 200, "")
				if ord.OrderStatus != "EXPIRED" || ord.PaymentStatus != "FAILED" {
					t.Fatalf("unexpected order after expired retry: %s", ord.Body)
				}
				oevs := OrderEvents(t, cs.Pool, first.ID)
				if len(oevs) != 3 || oevs[1].EventType != "PaymentFailed" || oevs[2].EventType != "OrderExpired" {
					t.Fatalf("unexpected order events: %+v", oevs)
				}

				// A further retry with a new key gets 409 RESERVATION_EXPIRED without emitting another OrderExpired.
				Checkout(t, gw1, u.Token, "exp-k3-"+mode, checkoutBody(r.ReservationID), 409, "RESERVATION_EXPIRED")
				if len(OrderEvents(t, cs.Pool, first.ID)) != 3 {
					t.Fatal("second retry against expired reservation wrote extra event")
				}
				// Earlier key returns current EXPIRED status without starting a payment.
				if replay := Checkout(t, gw0, u.Token, "exp-k1-"+mode, checkoutBody(r.ReservationID), 200, ""); replay.ID != first.ID || replay.Order != "EXPIRED" {
					t.Fatalf("earlier key on EXPIRED order: got %s", replay.Body)
				}
			})
		}
	})

	t.Run("concurrent retry keys racing on PAYMENT_FAILED create only one new attempt", func(t *testing.T) {
		u := EvalSetup(t, gw0, "s1", "retry-race", 5, 1)[0]
		r := Reserve(t, gw0, u.Token, "", reserveBody("s1", "retry-race", 1), 200, "")

		first := Checkout(t, gw0, u.Token, "race-k1", checkoutBody(r.ReservationID), 200, "")
		failOrder(t, u, first.ID)

		const n = 10
		results := make([]CheckoutResult, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				gw := gw0
				if i%2 == 1 {
					gw = gw1
				}
				res, err := TryCheckout(t.Context(), gw, u.Token, fmt.Sprintf("race-retry-%d", i), checkoutBody(r.ReservationID))
				if err != nil {
					t.Errorf("retry %d: %v", i, err)
					return
				}
				results[i] = res
			})
		}
		wg.Wait()

		for i, res := range results {
			switch {
			case res.Status == 200 && res.ID == first.ID && res.Order == "PENDING":
			case res.Status == 409 && res.Code == "CHECKOUT_IN_PROGRESS" && res.Header.Get("Retry-After") == "1":
			default:
				t.Fatalf("retry %d unexpected response: %d %s", i, res.Status, res.Body)
			}
		}

		var attempts, sagas, payments int
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT (SELECT count(*) FROM checkout.payment_attempts WHERE order_id = $1),
			       (SELECT count(*) FROM checkout.sagas WHERE order_id = $1),
			       (SELECT count(*) FROM checkout.mock_payments WHERE order_id = $1)`, first.ID,
		).Scan(&attempts, &sagas, &payments); err != nil {
			t.Fatal(err)
		}
		if attempts != 2 || sagas != 2 || payments != 2 {
			t.Fatalf("want 2 attempts/sagas/payments, got %d/%d/%d", attempts, sagas, payments)
		}
	})
}
