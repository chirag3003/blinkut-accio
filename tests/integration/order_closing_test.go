package integration

import (
	"bytes"
	"net/http"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// The broker loses inventory.stream, and the relay declares it again. Its
// offsets restart, far behind Checkout's checkpoint.
func TestOrdersCloseAfterInventoryStreamIsLost(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t, "CHECKOUT_PROJECTOR_HISTORY_TIMEOUT=1s")
	u, reservation, order := rs.failed(t, "lost-stream")
	for range 10 {
		rs.sentinel(t, s)
	}
	before := rs.checkpoint(t)
	WithBroker(t, s, func(ch *amqp.Channel) error {
		_, err := ch.QueueDelete(inventoryStream, false, false, false)
		return err
	})
	rs.cancel(t, u, reservation)
	waitForOrder(t, rs.GW, u, order, "CANCELLED", "FAILED", "NONE")
	expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderCancelled")
	if now := rs.checkpoint(t); now >= before {
		t.Fatalf("checkpoint is %d, want one of the new stream, below %d", now, before)
	}
	if !bytes.Contains(rs.Checkouts[0].Logs(t), []byte("checkout reservation stream history lost")) {
		t.Fatal("the loss was not reported")
	}
}

// No reservation event reaches Checkout, as when retention removes them unread.
func TestOrdersCloseWithoutReservationEvents(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "PAYMENT_WORKER_INTERVAL=50ms",
		"RESERVATION_RECONCILE_INTERVAL=500ms")
	cs.Inventory.Restart(t, "RESERVATION_TTL=4s")
	cs.Gateways[0].Restart(t)
	gw := cs.Gateways[0].URL
	buy := func(product string) (u EvalUser, reservation, order string) {
		u = EvalSetup(t, gw, "s1", product, 5, 1)[0]
		reservation = Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "").ReservationID
		order = Checkout(t, gw, u.Token, product, checkoutBody(reservation), 200, "").ID
		sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.failed"))
		waitForOrder(t, gw, u, order, "PAYMENT_FAILED", "FAILED", "NONE")
		return u, reservation, order
	}
	lapsed, _, lapsedOrder := buy("lapsed")
	dropped, reservation, droppedOrder := buy("dropped")
	expectCartResponse(t, gw, dropped.Token, http.MethodDelete, reservation, "", 204, "")

	waitForOrder(t, gw, lapsed, lapsedOrder, "EXPIRED", "FAILED", "NONE")
	waitForOrder(t, gw, dropped, droppedOrder, "CANCELLED", "FAILED", "NONE")
	expectOrderEvents(t, cs, lapsedOrder, "OrderCreated PaymentFailed OrderExpired")
	expectOrderEvents(t, cs, droppedOrder, "OrderCreated PaymentFailed OrderCancelled")
	CheckStock(t, cs.Pool, "s1", "lapsed", 5)
}

func TestReplayedContradictionIsFlagged(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t)
	u, reservation, order := rs.buy(t, "contradicted")
	sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
	waitForOrder(t, rs.GW, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
	event, err := events.NewReservationExpired("s1", "contradicted", 3, uuid.MustParse(reservation), 2, 5, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	if _, err := rs.Pool.Exec(t.Context(), `INSERT INTO checkout.dead_letter_events (
		id, consumer_name, stream_name, stream_offset, event_id, event_type, raw_payload, error_reason
	) VALUES ($1, 'checkout-reservations', 'inventory.stream', 0, $2, 'ReservationExpired', $3, 'rejected')`,
		id, event.EventID, encodeStockEvent(t, event)); err != nil {
		t.Fatal(err)
	}
	out, err := operatorCommand(t, s, "checkout", "dlq", "replay", "-source", "consumer", "-id", id).CombinedOutput()
	if err != nil {
		t.Fatalf("replay: %v\n%s", err, out)
	}
	if !bytes.Contains(out, []byte("reservation ended for a confirmed order")) || !bytes.Contains(out, []byte(order)) {
		t.Fatalf("the contradiction was not flagged:\n%s", out)
	}
	waitForOrder(t, rs.GW, u, order, "CONFIRMED", "SUCCEEDED", "NONE")
}
