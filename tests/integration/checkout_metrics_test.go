package integration

import (
	"testing"
	"time"
)

// TestCheckoutMetrics drives a successful, a declined, a timed out and a
// refunded payment over two replicas, with replays and duplicate callbacks, and
// reads what an operator is told about them.
func TestCheckoutMetrics(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	receiver := NewReceiver(t)
	cs := StartCheckout(t, s, 2, append(receiver.Env(), "MOCK_PAYMENT_PROFILE=manual",
		"PAYMENT_WORKER_INTERVAL=50ms", "PAYMENT_RETRY_BASE=50ms", "PAYMENT_RETRY_CAP=200ms")...)
	cs.Gateways[0].Restart(t, receiver.Env()...)
	gw := cs.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "metered", 10, 3)

	order := func(u EvalUser) (reservation, id string) {
		reservation = Reserve(t, gw, u.Token, "", reserveBody("s1", "metered", 2), 200, "").ReservationID
		return reservation, Checkout(t, gw, u.Token, "key-"+reservation, checkoutBody(reservation), 200, "").ID
	}
	paidReservation, paid := order(users[0])
	_, declined := order(users[1])
	lateReservation, late := order(users[2])
	Checkout(t, gw, users[0].Token, "key-"+paidReservation, checkoutBody(paidReservation), 200, "")

	// The confirmed saga began an hour ago, and the replicas that began it are
	// gone before it ends.
	if _, err := cs.Pool.Exec(t.Context(), `UPDATE checkout.sagas SET created_at = created_at - interval '1 hour'
		WHERE order_id = $1`, paid); err != nil {
		t.Fatal(err)
	}
	for _, p := range cs.Checkouts {
		p.Restart(t)
	}
	Eventually(t, 5*time.Second, func() bool { // The Gateway drops its old connections.
		o, err := TryGetOrder(t.Context(), gw, users[0].Token, paid)
		return err == nil && o.Status == 200
	})
	success := attemptEvent(t, cs, paid, 1, "payment.succeeded")
	sendEvent(t, gw, success)
	waitForOrder(t, gw, users[0], paid, "CONFIRMED", "SUCCEEDED", "NONE")
	sendEvent(t, gw, success) // The same delivery again.
	sendEvent(t, gw, attemptEvent(t, cs, paid, 1, "payment.succeeded"))
	waitForReceipts(t, cs, paid, 2)

	failure := attemptEvent(t, cs, declined, 1, "payment.failed")
	sendEvent(t, gw, failure)
	waitForOrder(t, gw, users[1], declined, "PAYMENT_FAILED", "FAILED", "NONE")
	sendEvent(t, gw, failure)
	sendEvent(t, gw, attemptEvent(t, cs, declined, 1, "payment.failed"))
	waitForReceipts(t, cs, declined, 2)

	endHold(t, cs, lateReservation, late)
	waitForOrder(t, gw, users[2], late, "EXPIRED", "TIMED_OUT", "NONE")
	sendEvent(t, gw, attemptEvent(t, cs, late, 1, "payment.succeeded"))
	waitForOrder(t, gw, users[2], late, "REFUND_PENDING", "SUCCEEDED", "PENDING")
	Eventually(t, 10*time.Second, func() bool { // The provider has the request.
		var n int
		err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.payment_attempts
			WHERE order_id = $1 AND refund_id IS NOT NULL`, late).Scan(&n)
		return err == nil && n == 1
	})
	refund := attemptEvent(t, cs, late, 1, "refund.succeeded")
	sendEvent(t, gw, refund)
	waitForOrder(t, gw, users[2], late, "REFUNDED", "SUCCEEDED", "REFUNDED")
	sendEvent(t, gw, refund)
	sendEvent(t, gw, attemptEvent(t, cs, late, 1, "refund.succeeded"))
	waitForReceipts(t, cs, late, 3)

	Eventually(t, 10*time.Second, func() bool {
		return receiver.Total("checkout", "checkout.reservation.projection.lag", nil) > 0 &&
			receiver.Total("gateway", "redis.client.request.duration", map[string]string{"result": "ok"}) > 0
	})
	for _, p := range cs.Checkouts {
		p.Stop(t) // Flushes what is left to export.
	}
	for metric, want := range map[string]float64{
		"checkout.orders.created":     3,
		"checkout.orders.confirmed":   1,
		"checkout.payments.failed":    1,
		"checkout.payments.timed_out": 1,
		"checkout.refunds.completed":  1,
	} {
		if got := receiver.Total("checkout", metric, nil); got != want {
			t.Errorf("%s is %v, want %v", metric, got, want)
		}
	}
	// A late capture reopens the timed out saga, which then ends again.
	for _, result := range []string{"confirmed", "payment_failed", "timed_out", "refunded"} {
		if got := receiver.Total("checkout", "checkout.saga.duration", map[string]string{"result": result}); got != 1 {
			t.Errorf("%v sagas ended %s, want 1", got, result)
		}
	}
	if got := receiver.Sum("checkout", "checkout.saga.duration", map[string]string{"result": "confirmed"}); got < 3600 || got > 3700 {
		t.Errorf("the confirmed saga took %vs, want just over an hour", got)
	}
	// Seven receipts were stored: a repeated delivery is not another one.
	if got := receiver.Total("checkout", "checkout.webhook.processing.duration", map[string]string{"result": "processed"}); got != 7 {
		t.Errorf("%v receipts processed, want 7", got)
	}
	for _, pool := range []string{"customer", "payments", "background"} {
		labels := map[string]string{"pool": pool}
		if receiver.Total("checkout", "db.pool.acquires", labels) == 0 || receiver.Total("checkout", "db.pool.acquire_time", labels) == 0 {
			t.Errorf("no acquisition time for the %s pool", pool)
		}
	}
}
