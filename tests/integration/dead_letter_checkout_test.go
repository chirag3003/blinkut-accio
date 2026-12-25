package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

func TestReplayCheckoutReservationEndClosesOrder(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t)
	user, reservation, order := rs.failed(t, "replay")
	event, err := events.NewReservationExpired("s1", "replay", 3, uuid.MustParse(reservation), 2, 5, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	raw := encodeStockEvent(t, event)
	for offset := range 2 {
		id := uuid.NewString()
		if _, err := rs.Pool.Exec(t.Context(), `INSERT INTO checkout.dead_letter_events (
			id, consumer_name, stream_name, stream_offset, event_id, event_type, raw_payload, error_reason
		) VALUES ($1, 'checkout-reservations', 'inventory.stream', $2, $3, 'ReservationExpired', $4,
		          'old handler rejected the payload')`, id, offset, event.EventID, raw); err != nil {
			t.Fatal(err)
		}
		mustRunCommand(t, s, "checkout", "dlq", "replay", "-source", "consumer", "-id", id)
		wantLetter(t, s, "checkout", "consumer", id, "REPLAYED", raw, 1)
	}
	waitForOrder(t, rs.GW, user, order, "EXPIRED", "FAILED", "NONE")
	expectOrderEvents(t, rs.CheckoutStack, order, "OrderCreated PaymentFailed OrderExpired")
}

func TestReplayCheckoutWebhooks(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success", "MOCK_PAYMENT_MIN_DELAY=30ms",
		"MOCK_PAYMENT_MAX_DELAY=30ms", "WEBHOOK_INBOX_MAX_ATTEMPTS=1")
	gw := cs.Gateways[0].URL

	type request struct{ body, signature string }
	requests := make(chan request, 2)
	var calls atomic.Int32
	link := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case requests <- request{string(body), r.Header.Get("X-Signature")}:
		default:
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusUnprocessableEntity)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(link.Close)
	take := func() request {
		t.Helper()
		select {
		case r := <-requests:
			return r
		case <-time.After(8 * time.Second):
			t.Fatal("dispatch did not reach the receiver")
			return request{}
		}
	}
	cs.Checkouts[0].Restart(t, "GATEWAY_URL="+link.URL)
	cs.Gateways[0].Restart(t)
	allowCapture := refuseCaptures(t, cs)
	user := EvalSetup(t, gw, "s1", "cake", 5, 1)[0]
	hold := Reserve(t, gw, user.Token, "", reserveBody("s1", "cake", 2), 200, "")
	order := Checkout(t, gw, user.Token, "replay", checkoutBody(hold.ReservationID), 200, "").ID
	first := take()
	Eventually(t, 5*time.Second, func() bool {
		return strings.Contains(string(cs.Checkouts[0].Logs(t)), "mock delivery dead-lettered")
	})
	dispatchID := onlyDeadLetterID(t, s, "checkout", "webhook_dispatch")
	firstSecond := time.Now().Unix()
	Eventually(t, 3*time.Second, func() bool { return time.Now().Unix() > firstSecond })
	mustRunCommand(t, s, "checkout", "dlq", "replay", "-source", "webhook_dispatch", "-id", dispatchID)
	replayed := take()
	if replayed.body != first.body || replayed.signature == first.signature {
		t.Fatal("dispatch must sign the original bytes again")
	}

	postWebhook(t, gw, replayed.body, "application/json", replayed.signature, 200)
	Eventually(t, 5*time.Second, func() bool {
		return strings.Contains(string(cs.Checkouts[0].Logs(t)), `"status":"DEAD_LETTER"`)
	})
	receiptID := onlyDeadLetterID(t, s, "checkout", "webhook_inbox")
	var env struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal([]byte(first.body), &env); err != nil || receiptID != env.EventID || receiptID == dispatchID {
		t.Fatalf("dispatch and inbox should use their own IDs: %q, %q (%v)", dispatchID, receiptID, err)
	}
	allowCapture()
	mustRunCommand(t, s, "checkout", "dlq", "replay", "-source", "webhook_inbox", "-id", receiptID)
	expectConfirmed(t, cs, user, order, "cake")
	waitForReceipts(t, cs, order, 1)
	out := mustRunCommand(t, s, "checkout", "dlq", "inspect", "-source", "webhook_inbox", "-id", receiptID)
	if !strings.Contains(out, "processing failed") {
		t.Fatalf("inbox history was lost: %s", out)
	}
}
