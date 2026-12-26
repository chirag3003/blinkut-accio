package integration

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

// reservationStack is a Checkout whose payments only the test resolves.
type reservationStack struct {
	*CheckoutStack
	Link *InventoryLink
	GW   string
}

func startReservationStack(t *testing.T, env ...string) (*Stack, *reservationStack) {
	t.Helper()
	s := NewStack(t)
	cs, link := StartCheckoutLinked(t, s, 1, append([]string{"MOCK_PAYMENT_PROFILE=manual", "PAYMENT_WORKER_INTERVAL=50ms",
		"PAYMENT_RETRY_BASE=50ms", "PAYMENT_RETRY_CAP=200ms", "SAGA_LEASE_DURATION=3s"}, env...)...)
	return s, &reservationStack{CheckoutStack: cs, Link: link, GW: cs.Gateways[0].URL}
}

func (rs *reservationStack) buy(t *testing.T, product string) (u EvalUser, reservation, order string) {
	t.Helper()
	u = EvalSetup(t, rs.GW, "s1", product, 5, 1)[0]
	reservation = Reserve(t, rs.GW, u.Token, "", reserveBody("s1", product, 2), 200, "").ReservationID
	order = Checkout(t, rs.GW, u.Token, "first-"+product, checkoutBody(reservation), 200, "").ID
	return u, reservation, order
}

// failed leaves a retryable order with its reservation ACTIVE again.
func (rs *reservationStack) failed(t *testing.T, product string) (u EvalUser, reservation, order string) {
	t.Helper()
	u, reservation, order = rs.buy(t, product)
	sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.failed"))
	waitForOrder(t, rs.GW, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
	return u, reservation, order
}

func (rs *reservationStack) cancel(t *testing.T, u EvalUser, reservation string) {
	t.Helper()
	expectCartResponse(t, rs.GW, u.Token, http.MethodDelete, reservation, "", 204, "")
}

// consumed waits until Checkout has handled the end of a reservation.
func (rs *reservationStack) consumed(t *testing.T, reservation string) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		var n int
		err := rs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.reservation_ends WHERE reservation_id = $1`, reservation).Scan(&n)
		return err == nil && n > 0
	})
}

func (rs *reservationStack) checkpoint(t *testing.T) (offset int64) {
	t.Helper()
	if err := rs.Pool.QueryRow(t.Context(), `SELECT COALESCE(max(last_processed_offset), -1) FROM checkout.consumer_checkpoints
		WHERE stream_name = 'inventory.stream'`).Scan(&offset); err != nil {
		t.Fatal(err)
	}
	return offset
}

// publishEnd publishes a reservation event that Inventory did not produce, and
// returns its bytes for publishing again.
func publishEnd(t *testing.T, s *Stack, reservation string) []byte {
	t.Helper()
	event, err := events.NewReservationExpired("s1", "synthetic", 1, uuid.MustParse(reservation), 2, 3, "corr-synthetic", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	body := encodeStockEvent(t, event)
	publishStock(t, s, body)
	return body
}

// sentinel proves that everything published before it has been handled.
func (rs *reservationStack) sentinel(t *testing.T, s *Stack) {
	t.Helper()
	reservation := uuid.NewString()
	publishEnd(t, s, reservation)
	rs.consumed(t, reservation)
}

func TestReservationEvents(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t)

	t.Run("a cancelled reservation cancels a retryable order", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "cancelled")
		// A smaller quantity returns a unit but does not end the reservation.
		expectCartResponse(t, rs.GW, u.Token, http.MethodPatch, reservation, `{"qty":1}`, 200, "")
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "cancelled", 3))
		rs.sentinel(t, s)
		waitForOrder(t, rs.GW, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
		rs.cancel(t, u, reservation)
		waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
		Checkout(t, rs.GW, u.Token, "again", checkoutBody(reservation), 409, "RESERVATION_RELEASED")
		var kinds []string
		var released uuid.UUID
		for _, e := range StockEvents(t, rs.Pool, "s1", "cancelled") {
			kinds = append(kinds, e.EventType)
			released = e.EventID
		}
		if cause := OrderEvents(t, rs.Pool, order)[2].CausationID; cause == nil || *cause != released {
			t.Fatalf("OrderCancelled is caused by %v, want ReservationReleased %s", cause, released)
		}
		if got := strings.Join(kinds, " "); got != "StockInitialized StockReserved StockAdjusted ReservationReleased" {
			t.Fatalf("stock events %q", got)
		}
		if stock := CheckStock(t, rs.Pool, "s1", "cancelled", 5); stock.Available != 5 {
			t.Fatalf("stock: %+v", stock)
		}
	})

	t.Run("an expired reservation expires a retryable order", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "expired")
		pgExec(t, rs.Pool, `UPDATE inventory.reservations SET expires_at = now() - interval '1 second' WHERE id = '`+reservation+`'`)
		waitForOrder(t, rs.GW, u, order, "EXPIRED", "FAILED", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderExpired")
	})

	t.Run("redeliveries, unrelated events and malformed events change nothing", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "redelivered")
		body := publishEnd(t, s, reservation)
		waitForOrder(t, rs.GW, u, order, "EXPIRED", "FAILED", "NONE")

		adjusted, err := events.NewStockAdjusted("s1", "synthetic", 2, events.StockAdjustedData{
			ReservationID: uuid.MustParse(reservation), Reason: events.QuantityDecreased, QuantityDelta: 1, AvailableQty: 2,
		}, "corr-synthetic", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		malformed := []byte("{\"event_type\":\"ReservationExpired\",\x00")
		publishStock(t, s, body, encodeStockEvent(t, adjusted), body)
		publishStock(t, s, malformed)
		publishEnd(t, s, uuid.NewString()) // No order has this reservation.
		publishEnd(t, s, reservation)      // Another event for a closed order.
		rs.sentinel(t, s)

		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderExpired")
		var raw []byte
		if err := rs.Pool.QueryRow(t.Context(), `SELECT raw_payload FROM checkout.dead_letter_events`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, malformed) {
			t.Fatalf("quarantined %q, want %q", raw, malformed)
		}
	})

	t.Run("a confirmed order is preserved and the event flagged", func(t *testing.T) {
		u, reservation, order := rs.buy(t, "confirmed")
		sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
		waitForOrder(t, rs.GW, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
		publishEnd(t, s, reservation)
		rs.sentinel(t, s)
		waitForOrder(t, rs.GW, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated OrderConfirmed")
		expectFlagged(t, rs.Checkouts[0], order)
	})

	// The reservation ends while the answer to /fail is still on its way, so
	// the order is pending when the event is consumed.
	for _, lost := range []bool{false, true} {
		name, product := "a cancellation that overtakes the failure still cancels", "overtaken"
		if lost {
			name, product = "a cancellation after a lost /fail reply cancels", "lost-reply"
		}
		t.Run(name, func(t *testing.T) {
			u, reservation, order := rs.buy(t, product)
			reached, answer := rs.holdReply(t, "fail", lost)
			sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.failed"))
			await(t, reached)
			rs.cancel(t, u, reservation)
			rs.consumed(t, reservation)
			waitForOrder(t, rs.GW, u, order, "PENDING", "FAILED", "NONE")
			answer()
			waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")
			expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
		})
	}

	// The test holds the order, so the consumer and the failure worker queue
	// for it in a chosen order. Either one must close the order.
	for _, consumerFirst := range []bool{true, false} {
		name, product := "the failure worker queues for the order before the consumer", "worker-first"
		if consumerFirst {
			name, product = "the consumer queues for the order before the failure worker", "consumer-first"
		}
		t.Run(name, func(t *testing.T) {
			u, reservation, order := rs.buy(t, product)
			reached, answer := rs.holdReply(t, "fail", false)
			sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.failed"))
			await(t, reached)
			release := holdLock(t, rs.CheckoutStack, lockOrder, reservation)
			end := func() {
				rs.cancel(t, u, reservation)
				waitForBlocked(t, rs.Pool, "LockOrderByReservation", 1)
			}
			fail := func() {
				answer()
				waitForBlocked(t, rs.Pool, "FailOrderRetryable", 1)
			}
			if consumerFirst {
				end()
				fail()
			} else {
				fail()
				end()
			}
			release()
			waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")
			expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
		})
	}

	t.Run("a cancellation while a retry is initiating cancels", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "initiating")
		reached, forward := make(chan struct{}), make(chan struct{})
		rs.Link.Intercept(func(c Command) *httptest.ResponseRecorder {
			if c.Action != "bind" {
				return c.Forward()
			}
			close(reached)
			c.Hold(forward)
			return c.Forward()
		})
		t.Cleanup(func() { rs.Link.Intercept(nil) })
		done := make(chan CheckoutResult)
		go func() {
			res, err := TryCheckout(t.Context(), rs.GW, u.Token, "second", checkoutBody(reservation))
			if err != nil {
				t.Error(err)
			}
			done <- res
		}()
		await(t, reached)
		rs.cancel(t, u, reservation)
		rs.consumed(t, reservation)
		close(forward)
		if res := <-done; res.Status != 409 || res.Code != "RESERVATION_RELEASED" {
			t.Fatalf("retry: %d %s", res.Status, res.Body)
		}
		waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
	})

	t.Run("repeating evaluation setup closes a retryable order", func(t *testing.T) {
		u, _, order := rs.failed(t, "reseeded")
		EvalSetup(t, rs.GW, "s1", "reseeded", 5, 1)
		waitForOrder(t, rs.GW, u, order, "EXPIRED", "FAILED", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderExpired")
	})

	t.Run("repeating evaluation setup closes a pending order", func(t *testing.T) {
		u, reservation, order := rs.buy(t, "abandoned")
		EvalSetup(t, rs.GW, "s1", "abandoned", 5, 1)
		waitForOrder(t, rs.GW, u, order, "EXPIRED", "TIMED_OUT", "NONE")
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated OrderExpired")
		if OrderEvents(t, rs.Pool, order)[1].CausationID == nil {
			t.Fatal("OrderExpired does not name the event that caused it")
		}
		// A capture that still arrives cannot be fulfilled.
		sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
		waitForOrder(t, rs.GW, u, order, "REFUND_PENDING", "SUCCEEDED", "PENDING")
		Checkout(t, rs.GW, u.Token, "after-refund", checkoutBody(reservation), 409, "RESERVATION_EXPIRED")
	})

	// Evaluation setup ends the reservation as the payment succeeds. The test
	// holds the order while the event and the callback both queue for it.
	for _, consumerFirst := range []bool{true, false} {
		name, product := "a capture applied before the end is consumed is refunded", "capture-first"
		if consumerFirst {
			name, product = "a capture applied after the end is consumed is refunded", "end-first"
		}
		t.Run(name, func(t *testing.T) {
			u, reservation, order := rs.buy(t, product)
			success := attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded")
			release := holdLock(t, rs.CheckoutStack, lockOrder, reservation)
			end := func() {
				EvalSetup(t, rs.GW, "s1", product, 5, 1)
				waitForBlocked(t, rs.Pool, "LockOrderByReservation", 1)
			}
			capture := func() {
				sendEvent(t, rs.GW, success)
				waitForBlocked(t, rs.Pool, "LockOrderByID", 1)
			}
			if consumerFirst {
				end()
				capture()
			} else {
				capture()
				end()
			}
			release()
			refundCapture(t, rs, u, order)
		})
	}

	t.Run("a capture awaiting confirmation when setup runs is refunded", func(t *testing.T) {
		u, reservation, order := rs.buy(t, "unconfirmed")
		reached, confirm := make(chan struct{}), make(chan struct{})
		rs.Link.Intercept(func(c Command) *httptest.ResponseRecorder {
			if c.Action != "confirm" {
				return c.Forward()
			}
			close(reached)
			c.Hold(confirm)
			return c.Forward()
		})
		t.Cleanup(func() { rs.Link.Intercept(nil) })
		sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
		await(t, reached)
		EvalSetup(t, rs.GW, "s1", "unconfirmed", 5, 1)
		rs.consumed(t, reservation)
		waitForOrder(t, rs.GW, u, order, "PENDING", "SUCCEEDED", "NONE")
		rs.Link.Intercept(nil)
		close(confirm)
		refundCapture(t, rs, u, order)
	})

	// Inventory cannot both sell and end a reservation. Should an event claim
	// so while the confirmation is being saved, the sale stands and is flagged.
	for _, consumerFirst := range []bool{true, false} {
		name, product := "a contradiction consumed after confirmation commits is flagged", "flag-after"
		if consumerFirst {
			name, product = "a contradiction consumed before confirmation commits is flagged", "flag-before"
		}
		t.Run(name, func(t *testing.T) {
			u, reservation, order := rs.buy(t, product)
			reached, answer := rs.holdReply(t, "confirm", false)
			sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
			await(t, reached)
			release := holdLock(t, rs.CheckoutStack, lockOrder, reservation)
			end := func() {
				publishEnd(t, s, reservation)
				waitForBlocked(t, rs.Pool, "LockOrderByReservation", 1)
			}
			confirm := func() {
				answer()
				waitForBlocked(t, rs.Pool, "ConfirmOrder", 1)
			}
			if consumerFirst {
				end()
				confirm()
			} else {
				confirm()
				end()
			}
			release()
			waitForOrder(t, rs.GW, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
			rs.sentinel(t, s)
			expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated OrderConfirmed")
			expectFlagged(t, rs.Checkouts[0], order)
		})
	}

	// Last, as it restarts Checkout.
	t.Run("a crash or redelivery has no second effect", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "crash")
		rs.sentinel(t, s)
		release := holdLock(t, rs.CheckoutStack, `LOCK TABLE checkout.consumer_checkpoints IN SHARE MODE`)
		rs.cancel(t, u, reservation)
		Eventually(t, 10*time.Second, func() bool {
			var blocked bool
			err := rs.Pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO "checkout"."consumer_checkpoints"%')`).Scan(&blocked)
			return err == nil && blocked
		})
		// The effect cannot commit without the checkpoint.
		waitForOrder(t, rs.GW, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
		rs.Checkouts[0].Kill(t)
		release()
		rs.Checkouts[0].Restart(t)
		rs.Gateways[0].Restart(t)
		waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")

		// Losing the checkpoint redelivers the whole stream.
		before := rs.checkpoint(t)
		rs.Checkouts[0].Stop(t)
		pgExec(t, rs.Pool, `DELETE FROM checkout.consumer_checkpoints`)
		rs.Checkouts[0].Restart(t)
		rs.Gateways[0].Restart(t)
		Eventually(t, 15*time.Second, func() bool { return rs.checkpoint(t) >= before })
		expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
	})
}

// holdReply lets Inventory carry out the next command of one kind and holds
// its answer back. A lost answer never arrives, so Checkout asks again.
func (rs *reservationStack) holdReply(t *testing.T, action string, lost bool) (reached <-chan struct{}, answer func()) {
	t.Helper()
	arrived, ready := make(chan struct{}), make(chan struct{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	rs.Link.Intercept(func(c Command) *httptest.ResponseRecorder {
		if c.Action != action {
			return c.Forward()
		}
		select {
		case <-first:
		default:
			c.Hold(ready)
			return c.Forward()
		}
		res := c.Forward()
		close(arrived)
		c.Hold(ready)
		if lost {
			return nil
		}
		return res
	})
	t.Cleanup(func() { rs.Link.Intercept(nil) })
	return arrived, func() { close(ready) }
}

func await(t *testing.T, reached <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("Checkout never reached the held command")
	}
}

func refundCapture(t *testing.T, rs *reservationStack, u EvalUser, order string) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		var status string
		err := rs.Pool.QueryRow(t.Context(), `SELECT refund_status FROM checkout.payment_attempts WHERE order_id = $1`, order).Scan(&status)
		return err == nil && status == "PENDING"
	})
	sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "refund.succeeded"))
	waitForOrder(t, rs.GW, u, order, "REFUNDED", "SUCCEEDED", "REFUNDED")
	expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated RefundInitiated RefundCompleted")
}

func expectFlagged(t *testing.T, checkout *Process, order string) {
	t.Helper()
	Eventually(t, 5*time.Second, func() bool {
		for line := range bytes.Lines(checkout.Logs(t)) {
			if bytes.Contains(line, []byte("reservation ended for a confirmed order")) && bytes.Contains(line, []byte(order)) {
				return true
			}
		}
		return false
	})
}
