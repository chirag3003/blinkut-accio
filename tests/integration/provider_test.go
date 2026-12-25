package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestProviderConfirmation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=duplicate")
	gw := cs.Gateways[0]
	u := EvalSetup(t, gw.URL, "s1", "coffee", 5, 1)[0]
	r := Reserve(t, gw.URL, u.Token, "", reserveBody("s1", "coffee", 2), 200, "")
	order := Checkout(t, gw.URL, u.Token, "coffee-order", checkoutBody(r.ReservationID), 200, "")
	expectConfirmed(t, cs, u, order.ID, "coffee")
	Eventually(t, 5*time.Second, func() bool {
		return bytes.Count(gw.Logs(t), []byte(`"route":"/api/payments/webhook"`)) >= 2
	})
	expectConfirmed(t, cs, u, order.ID, "coffee")

	// Leave the profile unset to exercise mixed, forcing its success branch.
	cs.Checkouts[0].Restart(t, "MOCK_PAYMENT_PROFILE=", "MOCK_PAYMENT_FAILURE_RATE=0")
	gw.Restart(t)
	u = EvalSetup(t, gw.URL, "s1", "sugar", 5, 1)[0]
	r = Reserve(t, gw.URL, u.Token, "", reserveBody("s1", "sugar", 2), 200, "")
	start := time.Now()
	order = Checkout(t, gw.URL, u.Token, "sugar-order", checkoutBody(r.ReservationID), 200, "")
	expectConfirmed(t, cs, u, order.ID, "sugar")
	if time.Since(start) < time.Second {
		t.Fatal("mixed payment delivered before minimum delay")
	}
}

func TestProviderDelivery(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success", "MOCK_PAYMENT_MIN_DELAY=30ms",
		"MOCK_PAYMENT_MAX_DELAY=30ms", "MOCK_DELIVERY_INTERVAL=20ms", "MOCK_DELIVERY_MAX_ATTEMPTS=3",
		"MOCK_DELIVERY_RETRY_BASE=80ms", "MOCK_DELIVERY_CONCURRENCY=1")
	type request struct {
		body, signature string
		at              time.Time
	}
	received := make(chan request, 16)
	var calls atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Path != "/api/payments/webhook" || r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("bad callback request")
		}
		received <- request{string(raw), r.Header.Get("X-Signature"), time.Now()}
		switch calls.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(429)
		case 2:
			w.WriteHeader(408)
		case 3:
			w.WriteHeader(204)
		case 4:
			w.WriteHeader(401)
		default:
			w.WriteHeader(503)
		}
	}))
	defer receiver.Close()
	cs.Checkouts[0].Restart(t, "GATEWAY_URL="+receiver.URL)
	cs.Gateways[0].Restart(t)
	gw := cs.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "tea", 6, 3)
	next := func(order string) request {
		t.Helper()
		select {
		case got := <-received:
			var stamp int64
			var event struct {
				EventID string `json:"event_id"`
				OrderID string `json:"order_id"`
				Type    string `json:"event_type"`
			}
			if err := json.Unmarshal([]byte(got.body), &event); err != nil || event.OrderID != order || event.EventID == "" || event.Type != "payment.succeeded" {
				t.Fatalf("unexpected event: %s", got.body)
			}
			if _, err := fmt.Sscanf(got.signature, "t=%d,", &stamp); err != nil || signature(got.body, webhookSecret, time.Unix(stamp, 0)) != got.signature {
				t.Fatal("invalid delivery signature")
			}
			return got
		case <-time.After(5 * time.Second):
			t.Fatal("missing delivery")
		}
		return request{}
	}
	for i, user := range users {
		res := Reserve(t, gw, user.Token, "", reserveBody("s1", "tea", 2), 200, "")
		order := Checkout(t, gw, user.Token, "tea", checkoutBody(res.ReservationID), 200, "")
		first := next(order.ID)
		if i != 1 {
			second, third := next(order.ID), next(order.ID)
			if first.body != second.body || second.body != third.body {
				t.Fatal("delivery changed bytes")
			}
			if i == 0 && (second.at.Sub(first.at) < time.Second || second.signature == first.signature) {
				t.Fatal("did not respect Retry-After and re-sign the event")
			}
		}
		if i > 0 {
			Eventually(t, 3*time.Second, func() bool {
				return strings.Count(string(cs.Checkouts[0].Logs(t)), "mock delivery dead-lettered") == i
			})
		}
	}
	if calls.Load() != 7 {
		t.Fatal("unexpected retry count")
	}
	CheckStock(t, cs.Pool, "s1", "tea", 6)
}
