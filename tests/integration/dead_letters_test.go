package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// Receiving a callback and applying it fail for different reasons, so each
// has its own budget. Neither loses the bytes, and neither decides the order.
func TestDeadLetters(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var metrics []byte
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/metrics" {
			mu.Lock()
			metrics = append(metrics, data...)
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(collector.Close)
	exported := func(name string) bool {
		mu.Lock()
		defer mu.Unlock()
		return bytes.Contains(metrics, []byte(name))
	}

	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success",
		"MOCK_PAYMENT_MIN_DELAY=10ms", "MOCK_PAYMENT_MAX_DELAY=10ms",
		"MOCK_DELIVERY_MAX_ATTEMPTS=2", "MOCK_DELIVERY_RETRY_BASE=20ms",
		"WEBHOOK_INBOX_MAX_ATTEMPTS=3", "PAYMENT_RETRY_BASE=20ms", "PAYMENT_WORKER_INTERVAL=50ms",
		"SAGA_SCAN_INTERVAL=100ms", "PAYMENT_RECONCILE_AFTER=1s", "PAYMENT_RECONCILE_INTERVAL=200ms",
		"STUCK_CHECK_INTERVAL=100ms", "SAGA_STUCK_RETRIES=2",
		"OTEL_EXPORTER_OTLP_ENDPOINT="+collector.URL, "OTEL_METRIC_EXPORT_INTERVAL=200")
	checkout, gateway := cs.Checkouts[0], cs.Gateways[0]
	logged := func(line string) func() bool {
		return func() bool { return bytes.Contains(checkout.Logs(t), []byte(line)) }
	}

	t.Run("a callback that cannot be applied", func(t *testing.T) {
		allow := refuseCaptures(t, cs)
		u := EvalSetup(t, gateway.URL, "s1", "inbox", 5, 1)[0]
		r := Reserve(t, gateway.URL, u.Token, "", reserveBody("s1", "inbox", 2), 200, "")
		order := Checkout(t, gateway.URL, u.Token, "inbox-key", checkoutBody(r.ReservationID), 200, "").ID
		Eventually(t, 10*time.Second, logged(`"webhook_receipts":1,"provider_deliveries":0`))
		var receipts, deliveries int
		var delivery string
		var same bool
		if err := cs.Pool.QueryRow(t.Context(), `SELECT i.attempt_count, d.attempt_count, d.status, i.payload = d.payload
			FROM checkout.webhook_inbox i JOIN checkout.mock_webhook_deliveries d USING (event_id)
			WHERE i.order_id = $1 AND i.status = 'DEAD_LETTER'`, order).Scan(&receipts, &deliveries, &delivery, &same); err != nil {
			t.Fatal(err)
		}
		if receipts != 3 || deliveries != 1 || delivery != "DELIVERED" || !same {
			t.Fatalf("receipt attempts %d, delivery attempts %d %s, same bytes %t", receipts, deliveries, delivery, same)
		}
		// The provider query keeps failing too, which an operator can see.
		Eventually(t, 10*time.Second, logged("checkout saga stuck"))
		Eventually(t, 10*time.Second, func() bool { return exported("checkout.stuck_work") && exported("webhook_receipt") })
		allow()
		expectConfirmed(t, cs, u, order, "inbox")
	})

	t.Run("a callback that cannot be delivered", func(t *testing.T) {
		bodies := make(chan string, 8)
		refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			bodies <- string(body)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer refusing.Close()
		checkout.Restart(t, "GATEWAY_URL="+refusing.URL)
		gateway.Restart(t)
		u := EvalSetup(t, gateway.URL, "s1", "outbound", 5, 1)[0]
		r := Reserve(t, gateway.URL, u.Token, "", reserveBody("s1", "outbound", 2), 200, "")
		order := Checkout(t, gateway.URL, u.Token, "outbound-key", checkoutBody(r.ReservationID), 200, "").ID
		expectConfirmed(t, cs, u, order, "outbound")
		Eventually(t, 10*time.Second, logged(`"webhook_receipts":1,"provider_deliveries":1`))
		var attempts, receipts int
		var payload string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT d.attempt_count, convert_from(d.payload, 'UTF8'),
			(SELECT count(*) FROM checkout.webhook_inbox i WHERE i.event_id = d.event_id)
			FROM checkout.mock_webhook_deliveries d JOIN checkout.mock_payments p USING (payment_id)
			WHERE p.order_id = $1 AND d.status = 'DEAD_LETTER'`, order).Scan(&attempts, &payload, &receipts); err != nil {
			t.Fatal(err)
		}
		if attempts != 2 || receipts != 0 || <-bodies != payload || <-bodies != payload {
			t.Fatalf("delivery attempts %d, receipts %d, payload %s", attempts, receipts, payload)
		}
	})
}
