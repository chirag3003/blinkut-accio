package integration

import (
	"bytes"
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

const lockRefunds = `LOCK TABLE checkout.mock_refunds IN SHARE MODE`

func refundIDs(t *testing.T, cs *CheckoutStack, order string) (id string, tries int) {
	t.Helper()
	if err := cs.Pool.QueryRow(t.Context(), `SELECT COALESCE(max(r.refund_id), ''), COALESCE(max(r.tries), 0)
		FROM checkout.mock_refunds r JOIN checkout.mock_payments p USING (payment_id) WHERE p.order_id = $1`, order).Scan(&id, &tries); err != nil {
		t.Fatal(err)
	}
	return id, tries
}

// Inventory refuses each captured payment, and Checkout is killed at every
// point between a commit and the next call. No callback is ever sent.
func TestRefundCrashRecovery(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1, "MOCK_PAYMENT_PROFILE=missing",
		"MOCK_PAYMENT_MIN_DELAY=10ms", "MOCK_PAYMENT_MAX_DELAY=10ms",
		"SAGA_LEASE_DURATION=1s", "SAGA_SCAN_INTERVAL=100ms", "PAYMENT_WORKER_INTERVAL=50ms",
		"PAYMENT_RECONCILE_AFTER=200ms", "PAYMENT_RECONCILE_INTERVAL=200ms")
	gw := cs.Gateways[0].URL
	restart := func(env ...string) {
		cs.Checkouts[0].Restart(t, env...)
		cs.Gateways[0].Restart(t)
	}
	// start returns once Checkout has asked to confirm a sale whose hold has
	// ended. The refusal reaches Checkout when refuse is called.
	start := func(t *testing.T, product string) (u EvalUser, reservation, order string, refuse func()) {
		t.Helper()
		u = EvalSetup(t, gw, "s1", product, 5, 1)[0]
		reservation = Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "").ReservationID
		reached, ready := make(chan struct{}, 8), make(chan struct{})
		link.Intercept(func(c Command) *httptest.ResponseRecorder {
			if c.Action != "confirm" {
				return c.Forward()
			}
			if _, err := cs.Pool.Exec(context.Background(), `UPDATE inventory.reservations SET payment_deadline = now() - interval '1 second' WHERE id = $1`, reservation); err != nil {
				t.Error(err)
			}
			res := c.Forward()
			reached <- struct{}{}
			c.Hold(ready)
			return res
		})
		t.Cleanup(func() { link.Intercept(nil) })
		order = Checkout(t, gw, u.Token, "key-"+product, checkoutBody(reservation), 200, "").ID
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
			t.Fatal("Checkout never confirmed")
		}
		return u, reservation, order, func() { close(ready) }
	}
	expectRefunded := func(t *testing.T, u EvalUser, order, product string) {
		t.Helper()
		waitForOrder(t, gw, u, order, "REFUNDED", "SUCCEEDED", "REFUNDED")
		expectOrderEvents(t, cs, order, "OrderCreated RefundInitiated RefundCompleted")
		expectRefund(t, cs, order, 1, 2, 20000)
		if stock := CheckStock(t, cs.Pool, "s1", product, 5); stock.Sold != 0 || stock.Available != 5 {
			t.Fatalf("stock: %+v", stock)
		}
	}

	for _, tc := range []struct {
		name, product, refund string
		requested             bool
		reach                 func(t *testing.T, reservation string, refuse func()) (clear func())
	}{
		{"refusal saved, intent not saved", "r1", "NONE", false,
			func(t *testing.T, reservation string, refuse func()) func() {
				order := holdLock(t, cs, lockOrder, reservation)
				refuse()
				waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
				return order
			}},
		{"intent saved, refund not requested", "r2", "PENDING", false,
			func(t *testing.T, _ string, refuse func()) func() {
				refunds := holdLock(t, cs, lockRefunds)
				refuse()
				waitForBlocked(t, cs.Pool, "RequestMockRefund", 1)
				return refunds
			}},
		{"refund created, not saved", "r3", "PENDING", true,
			func(t *testing.T, reservation string, refuse func()) func() {
				refunds := holdLock(t, cs, lockRefunds)
				refuse()
				waitForBlocked(t, cs.Pool, "RequestMockRefund", 1)
				attempt := holdLock(t, cs, `SELECT 1 FROM checkout.payment_attempts WHERE reservation_id = $1 FOR UPDATE`, reservation)
				refunds()
				waitForBlocked(t, cs.Pool, "SaveRefundID", 1)
				return attempt
			}},
		{"provider answered, outcome not saved", "r4", "PENDING", true,
			func(t *testing.T, reservation string, refuse func()) func() {
				refuse()
				var order func()
				Eventually(t, 10*time.Second, func() bool {
					id := ""
					err := cs.Pool.QueryRow(t.Context(), `SELECT COALESCE(refund_id, '') FROM checkout.payment_attempts WHERE reservation_id = $1`, reservation).Scan(&id)
					return err == nil && id != ""
				})
				order = holdLock(t, cs, lockOrder, reservation)
				waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
				return order
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, reservation, order, refuse := start(t, tc.product)
			clear := tc.reach(t, reservation, refuse)
			cs.Checkouts[0].Kill(t)
			var status string
			if err := cs.Pool.QueryRow(t.Context(), `SELECT refund_status FROM checkout.payment_attempts WHERE order_id = $1`, order).Scan(&status); err != nil {
				t.Fatal(err)
			}
			before, _ := refundIDs(t, cs, order)
			if step := sagaStep(t, cs, reservation); step != "COMPENSATING_REFUND" || status != tc.refund || tc.requested != (before != "") {
				t.Fatalf("crashed at %s, refund %s %q", step, status, before)
			}
			clear()
			restart()
			expectRefunded(t, u, order, tc.product)
			if after, tries := refundIDs(t, cs, order); before != "" && after != before || tries != 1 {
				t.Fatalf("refund %s became %s, tried %d times", before, after, tries)
			}
		})
	}

	t.Run("a failed refund is shown and tried again", func(t *testing.T) {
		restart("MOCK_REFUND_FAILURES=2")
		u, _, order, refuse := start(t, "r5")
		refuse()
		waitForOrder(t, gw, u, order, "REFUND_PENDING", "SUCCEEDED", "FAILED")
		expectRefunded(t, u, order, "r5")
		if _, tries := refundIDs(t, cs, order); tries != 3 {
			t.Fatalf("refund succeeded after %d tries, want 3", tries)
		}
	})
}

func TestLateSuccess(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=late_success",
		"MOCK_PAYMENT_MIN_DELAY=1s", "MOCK_PAYMENT_MAX_DELAY=1s", "PAYMENT_WORKER_INTERVAL=50ms",
		"SAGA_SCAN_INTERVAL=100ms", "PAYMENT_RECONCILE_INTERVAL=200ms")
	cs.Inventory.Restart(t, "PAYMENT_DEADLINE_TTL=1s")
	cs.Gateways[0].Restart(t)
	gw := cs.Gateways[0].URL
	expect := func(t *testing.T, product string) {
		t.Helper()
		u := EvalSetup(t, gw, "s1", product, 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "")
		order := Checkout(t, gw, u.Token, "key-"+product, checkoutBody(r.ReservationID), 200, "").ID
		waitForOrder(t, gw, u, order, "EXPIRED", "TIMED_OUT", "NONE")
		waitForOrder(t, gw, u, order, "REFUNDED", "SUCCEEDED", "REFUNDED")
		expectOrderEvents(t, cs, order, "OrderCreated OrderExpired RefundInitiated RefundCompleted")
		expectRefund(t, cs, order, 1, 2, 20000)
		if stock := CheckStock(t, cs.Pool, "s1", product, 5); stock.Sold != 0 || stock.Available != 5 {
			t.Fatalf("stock: %+v", stock)
		}
	}
	t.Run("callbacks bring the capture and the refund", func(t *testing.T) {
		cs.Checkouts[0].Restart(t, "SAGA_SCAN_INTERVAL=1h")
		cs.Gateways[0].Restart(t)
		expect(t, "told")
	})
	t.Run("queries find both when every callback is lost", func(t *testing.T) {
		cs.Checkouts[0].Restart(t, "SAGA_SCAN_INTERVAL=100ms", "PAYMENT_RECONCILE_AFTER=200ms", "GATEWAY_URL=http://127.0.0.1:1")
		cs.Gateways[0].Restart(t)
		expect(t, "asked")
	})
}

// The window for late captures closes while Checkout cannot learn, or cannot
// save, that a payment was captured. No callback tells it.
func TestLateCaptureWindow(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=late_success",
		"MOCK_PAYMENT_MIN_DELAY=100ms", "MOCK_PAYMENT_MAX_DELAY=100ms", "PAYMENT_WORKER_INTERVAL=50ms",
		"PAYMENT_RETRY_BASE=100ms", "PAYMENT_RETRY_CAP=200ms", "SAGA_SCAN_INTERVAL=100ms",
		"PAYMENT_RECONCILE_AFTER=200ms", "PAYMENT_RECONCILE_INTERVAL=200ms", "PAYMENT_LATE_CAPTURE_WINDOW=2s",
		"STUCK_CHECK_INTERVAL=100ms", "SAGA_STUCK_RETRIES=3")
	cs.Inventory.Restart(t, "PAYMENT_DEADLINE_TTL=1s")
	cs.Checkouts[0].Restart(t, "GATEWAY_URL=http://127.0.0.1:1")
	cs.Gateways[0].Restart(t)
	gw := cs.Gateways[0].URL
	exec := func(t *testing.T, sql string) {
		t.Helper()
		if _, err := cs.Pool.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	holds := func(t *testing.T, sql, order string) {
		t.Helper()
		Eventually(t, 10*time.Second, func() bool {
			var ok bool
			return cs.Pool.QueryRow(t.Context(), sql, order).Scan(&ok) == nil && ok
		})
	}
	for _, unreachable := range []bool{false, true} {
		name, product := "the capture cannot be saved", "unsaved"
		if unreachable {
			name, product = "the provider cannot be asked", "unasked"
		}
		t.Run(name, func(t *testing.T) {
			recover := refuseCaptures(t, cs)
			u := EvalSetup(t, gw, "s1", product, 5, 1)[0]
			r := Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "")
			order := Checkout(t, gw, u.Token, "key-"+product, checkoutBody(r.ReservationID), 200, "").ID
			waitForOrder(t, gw, u, order, "EXPIRED", "TIMED_OUT", "NONE")
			holds(t, `SELECT status = 'SUCCEEDED' FROM checkout.mock_payments WHERE order_id = $1`, order)
			if unreachable {
				exec(t, `ALTER TABLE checkout.mock_payments RENAME TO mock_payments_away`)
				recover()
				recover = func() { exec(t, `ALTER TABLE checkout.mock_payments_away RENAME TO mock_payments`) }
			}
			holds(t, `SELECT now() > payment_deadline + interval '2 seconds' FROM checkout.payment_attempts WHERE order_id = $1`, order)
			failures := func() int {
				return bytes.Count(cs.Checkouts[0].Logs(t), []byte("timed out payment could not be checked"))
			}
			before := failures()
			Eventually(t, 10*time.Second, func() bool { return failures() > before })
			Eventually(t, 10*time.Second, func() bool {
				for line := range bytes.Lines(cs.Checkouts[0].Logs(t)) {
					if bytes.Contains(line, []byte("checkout saga stuck")) && bytes.Contains(line, []byte(order)) {
						return true
					}
				}
				return false
			})

			recover()
			waitForOrder(t, gw, u, order, "REFUNDED", "SUCCEEDED", "REFUNDED")
			expectOrderEvents(t, cs, order, "OrderCreated OrderExpired RefundInitiated RefundCompleted")
			expectRefund(t, cs, order, 1, 2, 20000)
		})
	}
}
