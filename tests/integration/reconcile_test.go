package integration

import (
	"bytes"
	"testing"
	"time"
)

func TestPaymentReconciliation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 2, "MOCK_PAYMENT_PROFILE=missing",
		"MOCK_PAYMENT_MIN_DELAY=10ms", "MOCK_PAYMENT_MAX_DELAY=10ms",
		"PAYMENT_WORKER_INTERVAL=50ms", "SAGA_SCAN_INTERVAL=100ms",
		"PAYMENT_RECONCILE_AFTER=2s", "PAYMENT_RECONCILE_INTERVAL=1s")
	gw := cs.Gateways[0].URL
	start := func(t *testing.T, product string) (u EvalUser, reservation, order string) {
		t.Helper()
		u = EvalSetup(t, gw, "s1", product, 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "")
		return u, r.ReservationID, Checkout(t, gw, u.Token, "key-"+product, checkoutBody(r.ReservationID), 200, "").ID
	}
	send := func(t *testing.T, order string) {
		t.Helper()
		body := manualSuccess(t, cs, order)
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	}

	t.Run("a webhook that never comes", func(t *testing.T) {
		u, _, order := start(t, "never")
		expectConfirmed(t, cs, u, order, "never")
		for _, gateway := range cs.Gateways {
			if bytes.Contains(gateway.Logs(t), []byte("/api/payments/webhook")) {
				t.Fatal("the missing scenario sent a callback")
			}
		}
	})

	// Both sources have read the same success before either can save it.
	// Whichever is first in the queue applies it, and the other changes nothing.
	t.Run("the webhook arrives while the query's result is being saved", func(t *testing.T) {
		u, reservation, order := start(t, "query-first")
		release := holdLock(t, cs, lockOrder, reservation)
		waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
		send(t, order)
		waitForBlocked(t, cs.Pool, "LockOrderByID", 2)
		release()
		expectConfirmed(t, cs, u, order, "query-first")
	})
	t.Run("the query answers while the webhook is being applied", func(t *testing.T) {
		u, reservation, order := start(t, "hook-first")
		release := holdLock(t, cs, lockOrder, reservation)
		send(t, order)
		waitForBlocked(t, cs.Pool, "LockOrderByID", 2)
		release()
		expectConfirmed(t, cs, u, order, "hook-first")
	})
	t.Run("a webhook after the query settled the order", func(t *testing.T) {
		u, _, order := start(t, "late-hook")
		expectConfirmed(t, cs, u, order, "late-hook")
		send(t, order)
		Eventually(t, 5*time.Second, func() bool {
			var pending int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.webhook_inbox WHERE status <> 'PROCESSED'`).Scan(&pending)
			return err == nil && pending == 0
		})
		expectConfirmed(t, cs, u, order, "late-hook")
	})
}

// The documented intervals, observed without waiting them out.
func TestReconciliationSchedule(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual")
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "clock", 5, 1)[0]
	r := Reserve(t, gw, u.Token, "", reserveBody("s1", "clock", 2), 200, "")
	order := Checkout(t, gw, u.Token, "clock-key", checkoutBody(r.ReservationID), 200, "")
	next := func() (due time.Time, now time.Time) {
		t.Helper()
		if err := cs.Pool.QueryRow(t.Context(), `SELECT next_retry_at, clock_timestamp() FROM checkout.sagas WHERE order_id = $1`, order.ID).Scan(&due, &now); err != nil {
			t.Fatal(err)
		}
		return due, now
	}
	if due, now := next(); due.Sub(now) > 30*time.Second || due.Sub(now) < 25*time.Second {
		t.Fatalf("first query is due in %s, want 30s", due.Sub(now))
	}
	// 3 seconds overdue, as a scan every 5 seconds may find it.
	var due time.Time
	if err := cs.Pool.QueryRow(t.Context(), `UPDATE checkout.sagas SET next_retry_at = now() - interval '3 seconds'
		WHERE order_id = $1 RETURNING next_retry_at`, order.ID).Scan(&due); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 9*time.Second, func() bool {
		again, _ := next()
		return again.Equal(due.Add(15 * time.Second))
	})
	if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "PENDING" {
		t.Fatalf("an unresolved payment changed the order: %s", o.Body)
	}
}
