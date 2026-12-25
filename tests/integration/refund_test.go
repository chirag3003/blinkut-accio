package integration

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"
)

// attemptOf returns what an external sender knows about one payment attempt.
func attemptOf(t *testing.T, cs *CheckoutStack, order string, number int) (id, payment string, amount int64) {
	t.Helper()
	if err := cs.Pool.QueryRow(t.Context(), `SELECT id::text, provider_payment_id, amount
		FROM checkout.payment_attempts WHERE order_id = $1 AND attempt_number = $2`, order, number).Scan(&id, &payment, &amount); err != nil {
		t.Fatal(err)
	}
	return id, payment, amount
}

// attemptEvent is a signed outcome for one attempt. Each call is a new event.
func attemptEvent(t *testing.T, cs *CheckoutStack, order string, number int, kind string) string {
	t.Helper()
	id, payment, amount := attemptOf(t, cs, order, number)
	return buildPaymentEvent(order, payment, id, amount, kind)
}

func sendEvent(t *testing.T, gw, body string) {
	t.Helper()
	postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
}

func waitForOrder(t *testing.T, gw string, u EvalUser, order, status, payment, refund string) {
	t.Helper()
	var last OrderResponse
	defer func() {
		if t.Failed() {
			t.Logf("order is %s, want %s %s %s", last.Body, status, payment, refund)
		}
	}()
	Eventually(t, 10*time.Second, func() bool {
		last = GetOrder(t, gw, u.Token, order, 200, "")
		return last.OrderStatus == status && last.PaymentStatus == payment && last.RefundStatus == refund
	})
}

// waitForReceipts waits until every callback of an order has been applied.
func waitForReceipts(t *testing.T, cs *CheckoutStack, order string, n int) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		var done, all int
		err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE status = 'PROCESSED'), count(*)
			FROM checkout.webhook_inbox WHERE order_id = $1`, order).Scan(&done, &all)
		return err == nil && done == n && all == n
	})
}

func expectOrderEvents(t *testing.T, cs *CheckoutStack, order, want string) []events.Envelope {
	t.Helper()
	all := OrderEvents(t, cs.Pool, order)
	var got []string
	for _, e := range all {
		got = append(got, e.EventType)
	}
	if strings.Join(got, " ") != want {
		t.Fatalf("order events %q, want %q", got, want)
	}
	return all
}

// expectRefund checks the refund of one attempt: a single provider refund for
// the whole captured amount, announced once at each end for that attempt.
func expectRefund(t *testing.T, cs *CheckoutStack, order string, number int, qty, amount int64) {
	t.Helper()
	attempt, payment, _ := attemptOf(t, cs, order, number)
	var refunds int
	var id, key, status string
	var refunded int64
	if err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) OVER (), refund_id, refund_key, status, amount
		FROM checkout.mock_refunds WHERE payment_id = $1`, payment).Scan(&refunds, &id, &key, &status, &refunded); err != nil {
		t.Fatal(err)
	}
	if refunds != 1 || key != "refund:"+payment || status == "FAILED" || refunded != amount {
		t.Fatalf("provider has %d refunds, %s %s of %d; want one of %d", refunds, key, status, refunded, amount)
	}
	var kinds []string
	for _, e := range OrderEvents(t, cs.Pool, order) {
		if !strings.HasPrefix(e.EventType, "Refund") {
			continue
		}
		var data events.OrderEventData
		if err := json.Unmarshal(e.Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.PaymentAttemptID == nil {
			t.Fatalf("%s names no attempt: %s", e.EventType, e.Data)
		}
		if data.PaymentAttemptID.String() != attempt {
			continue
		}
		kinds = append(kinds, e.EventType)
		if data.Qty != qty || data.Amount != amount {
			t.Fatalf("%s is not for the attempt's own amount: %s", e.EventType, e.Data)
		}
		if e.EventType == "RefundCompleted" && (data.RefundID == nil || *data.RefundID != id) {
			t.Fatalf("RefundCompleted for refund %s: %s", id, e.Data)
		}
	}
	if strings.Join(kinds, " ") != "RefundInitiated RefundCompleted" {
		t.Fatalf("refund events of attempt %d: %q", number, kinds)
	}
}

func setQty(t *testing.T, cs *CheckoutStack, reservation, product string, from, to int64) {
	t.Helper()
	if _, err := cs.Pool.Exec(t.Context(), `WITH line AS (
			UPDATE inventory.reservations SET qty = $3 WHERE id = $1 AND status = 'ACTIVE' RETURNING store_id
		) UPDATE inventory.stocks s SET available = available - $4, reserved = reserved + $4
		FROM line WHERE s.store_id = line.store_id AND s.product_id = $2`, reservation, product, to, to-from); err != nil {
		t.Fatal(err)
	}
}

// endHold passes the payment deadline on both sides.
func endHold(t *testing.T, cs *CheckoutStack, reservation, order string) {
	t.Helper()
	for _, sql := range []string{
		`UPDATE inventory.reservations SET payment_deadline = now() - interval '1 second' WHERE id = $1 AND $2 <> ''`,
		`UPDATE checkout.payment_attempts SET payment_deadline = now() - interval '1 second' WHERE reservation_id = $1 AND order_id::text = $2 AND payment_status = 'PENDING'`,
	} {
		if _, err := cs.Pool.Exec(t.Context(), sql, reservation, order); err != nil {
			t.Fatal(err)
		}
	}
}

// Every outcome here comes from an external sender. The provider resolves
// nothing by itself.
func TestRefundOutcomes(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 2, "MOCK_PAYMENT_PROFILE=manual", "PAYMENT_WORKER_INTERVAL=50ms",
		"PAYMENT_RETRY_BASE=50ms", "PAYMENT_RETRY_CAP=200ms")
	gw, gw2 := cs.Gateways[0].URL, cs.Gateways[1].URL
	buy := func(t *testing.T, u EvalUser, product string, qty int) (reservation, order string) {
		t.Helper()
		reservation = Reserve(t, gw, u.Token, "", reserveBody("s1", product, qty), 200, "").ReservationID
		return reservation, Checkout(t, gw, u.Token, "first-"+product, checkoutBody(reservation), 200, "").ID
	}
	// failed leaves an order whose first attempt failed, with its hold restored.
	failed := func(t *testing.T, product string) (u EvalUser, reservation, order string) {
		t.Helper()
		u = EvalSetup(t, gw, "s1", product, 5, 1)[0]
		reservation, order = buy(t, u, product, 2)
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.failed"))
		waitForOrder(t, gw, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
		return u, reservation, order
	}
	retry := func(t *testing.T, u EvalUser, reservation, product string) {
		t.Helper()
		setQty(t, cs, reservation, product, 2, 3)
		if again := Checkout(t, gw2, u.Token, "second-"+product, checkoutBody(reservation), 200, ""); again.Order != "PENDING" {
			t.Fatalf("retry: %s", again.Body)
		}
	}
	refunded := func(t *testing.T, order string) {
		t.Helper()
		// Checkout has decided to refund, but may not know the refund's ID yet.
		// The callback must wait for it.
		Eventually(t, 10*time.Second, func() bool {
			var status string
			err := cs.Pool.QueryRow(t.Context(), `SELECT refund_status FROM checkout.payment_attempts WHERE order_id = $1 AND attempt_number = 1`, order).Scan(&status)
			return err == nil && status == "PENDING"
		})
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "refund.succeeded"))
	}
	// A confirmed order looks the same whatever happened to its first attempt.
	expectUndisturbed := func(t *testing.T, u EvalUser, order, product string) {
		t.Helper()
		o := GetOrder(t, gw, u.Token, order, 200, "")
		if o.OrderStatus != "CONFIRMED" || o.PaymentStatus != "SUCCEEDED" || o.RefundStatus != "NONE" || o.Qty == nil || *o.Qty != 3 || *o.Amount != 30000 {
			t.Fatalf("confirmed order was disturbed: %s", o.Body)
		}
		if stock := CheckStock(t, cs.Pool, "s1", product, 5); stock.Sold != 3 || stock.Available != 2 || stock.Reserved != 0 {
			t.Fatalf("stock: %+v", stock)
		}
	}

	t.Run("a capture after the units were sold elsewhere", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "gone", 2, 2)
		reservation, order := buy(t, users[0], "gone", 2)
		endHold(t, cs, reservation, order)
		waitForOrder(t, gw, users[0], order, "EXPIRED", "TIMED_OUT", "NONE")
		_, other := buy(t, users[1], "gone", 2)
		sendEvent(t, gw, attemptEvent(t, cs, other, 1, "payment.succeeded"))
		waitForOrder(t, gw, users[1], other, "CONFIRMED", "SUCCEEDED", "NONE")

		// Two replicas receive the same capture, and another event for it.
		capture := attemptEvent(t, cs, order, 1, "payment.succeeded")
		sendEvent(t, gw, capture)
		sendEvent(t, gw2, capture)
		sendEvent(t, gw2, attemptEvent(t, cs, order, 1, "payment.succeeded"))
		waitForOrder(t, gw, users[0], order, "REFUND_PENDING", "SUCCEEDED", "PENDING")

		// The provider gives up, then succeeds after all.
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "refund.failed"))
		waitForReceipts(t, cs, order, 3)
		if o := GetOrder(t, gw, users[0].Token, order, 200, ""); o.OrderStatus != "REFUND_PENDING" || o.PaymentStatus != "SUCCEEDED" {
			t.Fatalf("failed refund: %s", o.Body)
		}
		done := attemptEvent(t, cs, order, 1, "refund.succeeded")
		sendEvent(t, gw, done)
		sendEvent(t, gw2, done)
		sendEvent(t, gw2, attemptEvent(t, cs, order, 1, "refund.succeeded"))
		waitForOrder(t, gw, users[0], order, "REFUNDED", "SUCCEEDED", "REFUNDED")
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "refund.failed"))
		waitForReceipts(t, cs, order, 6)

		waitForOrder(t, gw, users[0], order, "REFUNDED", "SUCCEEDED", "REFUNDED")
		expectOrderEvents(t, cs, order, "OrderCreated OrderExpired RefundInitiated RefundCompleted")
		expectRefund(t, cs, order, 1, 2, 20000)
		if stock := CheckStock(t, cs.Pool, "s1", "gone", 2); stock.Sold != 2 || stock.Available != 0 {
			t.Fatalf("stock: %+v", stock)
		}
	})

	t.Run("an older attempt captures after a newer one confirmed", func(t *testing.T) {
		u, reservation, order := failed(t, "older")
		retry(t, u, reservation, "older")
		sendEvent(t, gw, attemptEvent(t, cs, order, 2, "payment.succeeded"))
		waitForOrder(t, gw, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.succeeded"))
		refunded(t, order)
		Eventually(t, 10*time.Second, func() bool { return len(OrderEvents(t, cs.Pool, order)) == 5 })
		expectOrderEvents(t, cs, order, "OrderCreated PaymentFailed OrderConfirmed RefundInitiated RefundCompleted")
		expectRefund(t, cs, order, 1, 2, 20000)
		expectUndisturbed(t, u, order, "older")
	})

	// Inventory has sold the units. The older attempt's refund and the sale
	// queue for the same order in both orders.
	for _, first := range []string{"sale", "refund"} {
		t.Run(first+" is saved first", func(t *testing.T) {
			product := "race-" + first
			u, reservation, order := failed(t, product)
			retry(t, u, reservation, product)
			release := holdLock(t, cs, lockOrder, reservation)
			sale := func() {
				// The capture itself needs the order, so its result is written as
				// a worker would have left it.
				if _, err := cs.Pool.Exec(t.Context(), `WITH a AS (
						UPDATE checkout.payment_attempts SET payment_status = 'SUCCEEDED' WHERE order_id = $1 AND attempt_number = 2 RETURNING id
					) UPDATE checkout.sagas SET current_step = 'PAYMENT_SUCCEEDED', next_retry_at = now()
					FROM a WHERE payment_attempt_id = a.id`, order); err != nil {
					t.Fatal(err)
				}
				waitForBlocked(t, cs.Pool, "ConfirmOrder", 1)
			}
			capture := func() {
				sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.succeeded"))
				waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
			}
			want := "OrderCreated PaymentFailed OrderConfirmed RefundInitiated RefundCompleted"
			if first == "sale" {
				sale()
				capture()
			} else {
				capture()
				sale()
				want = "" // Either may be saved next.
			}
			release()
			waitForOrder(t, gw, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
			refunded(t, order)
			Eventually(t, 10*time.Second, func() bool { return len(OrderEvents(t, cs.Pool, order)) == 5 })
			if want != "" {
				expectOrderEvents(t, cs, order, want)
			}
			expectRefund(t, cs, order, 1, 2, 20000)
			expectUndisturbed(t, u, order, product)
		})
	}

	t.Run("a refund closes a failed order to new attempts until it ends", func(t *testing.T) {
		u, reservation, order := failed(t, "closed")
		// A retry already waiting for the order must see the capture too.
		release := holdLock(t, cs, lockOrder, reservation)
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.succeeded"))
		waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
		waiting := make(chan CheckoutResult, 1)
		go func() {
			res, _ := TryCheckout(t.Context(), gw2, u.Token, "waiting", checkoutBody(reservation))
			waiting <- res
		}()
		waitForBlocked(t, cs.Pool, "LockOrderByReservation", 1)
		release()
		if res := <-waiting; res.Status != 409 || res.Code != "CHECKOUT_IN_PROGRESS" {
			t.Fatalf("retry behind a capture: %d %s", res.Status, res.Body)
		}
		// The hold is active, so the order can still be fulfilled by a retry.
		waitForOrder(t, gw, u, order, "PAYMENT_FAILED", "SUCCEEDED", "PENDING")
		if res := Checkout(t, gw, u.Token, "early", checkoutBody(reservation), 409, "CHECKOUT_IN_PROGRESS"); res.Header.Get("Retry-After") != "1" {
			t.Fatal("no Retry-After")
		}
		refunded(t, order)
		waitForOrder(t, gw, u, order, "PAYMENT_FAILED", "SUCCEEDED", "REFUNDED")
		retry(t, u, reservation, "closed")
		sendEvent(t, gw, attemptEvent(t, cs, order, 2, "payment.succeeded"))
		waitForOrder(t, gw, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
		expectOrderEvents(t, cs, order, "OrderCreated PaymentFailed RefundInitiated RefundCompleted OrderConfirmed")
		expectRefund(t, cs, order, 1, 2, 20000)
		expectUndisturbed(t, u, order, "closed")
	})

	// The hold ends after the capture instead of before it. The order still
	// says that money was taken and returned.
	for _, outstanding := range []bool{true, false} {
		t.Run(fmt.Sprintf("the hold ends with a refund outstanding %t", outstanding), func(t *testing.T) {
			product := fmt.Sprintf("ends-%t", outstanding)
			u, reservation, order := failed(t, product)
			retry(t, u, reservation, product)
			sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.succeeded"))
			Eventually(t, 10*time.Second, func() bool { return len(OrderEvents(t, cs.Pool, order)) == 3 })
			if o := GetOrder(t, gw, u.Token, order, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "PENDING" || o.RefundStatus != "NONE" {
				t.Fatalf("an older capture changed the live attempt: %s", o.Body)
			}
			if !outstanding {
				refunded(t, order)
				Eventually(t, 10*time.Second, func() bool { return len(OrderEvents(t, cs.Pool, order)) == 4 })
			}
			endHold(t, cs, reservation, order)
			if outstanding {
				waitForOrder(t, gw, u, order, "REFUND_PENDING", "TIMED_OUT", "NONE")
				refunded(t, order)
			}
			waitForOrder(t, gw, u, order, "REFUNDED", "TIMED_OUT", "NONE")
			expectRefund(t, cs, order, 1, 2, 20000)
			if stock := CheckStock(t, cs.Pool, "s1", product, 5); stock.Sold != 0 || stock.Available != 5 {
				t.Fatalf("stock: %+v", stock)
			}
		})
	}

	t.Run("no refund without a capture", func(t *testing.T) {
		u, _, order := failed(t, "unpaid")
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "refund.succeeded"))
		Eventually(t, 10*time.Second, func() bool {
			var dead int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.webhook_inbox WHERE order_id = $1 AND status = 'DEAD_LETTER'`, order).Scan(&dead)
			return err == nil && dead == 1
		})
		waitForOrder(t, gw, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
		expectOrderEvents(t, cs, order, "OrderCreated PaymentFailed")
	})
}
