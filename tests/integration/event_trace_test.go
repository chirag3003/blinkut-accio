package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

const webhookRoute = "/api/payments/webhook"

// findSpan returns a span of the service that has this name and attributes.
func findSpan(r *Receiver, service, name string, want map[string]string) (Span, bool) {
	spans := r.Spans()
	i := slices.IndexFunc(spans, func(s Span) bool { return s.Service == service && s.Name == name && has(s.Attributes, want) })
	if i < 0 {
		return Span{}, false
	}
	return spans[i], true
}

// awaitSpan waits for such a span to be exported.
func awaitSpan(t *testing.T, r *Receiver, service, name string, want map[string]string) Span {
	t.Helper()
	var span Span
	var found bool
	deadline := time.Now().Add(10 * time.Second)
	for !found && time.Now().Before(deadline) {
		if span, found = findSpan(r, service, name, want); !found {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !found {
		t.Fatalf("no span %q of %s with %v", name, service, want)
	}
	return span
}

// awaitLine waits for a replica to log a line with these fields.
func awaitLine(t *testing.T, replicas []*Process, want map[string]any) map[string]any {
	t.Helper()
	var line map[string]any
	Eventually(t, 10*time.Second, func() bool {
		for _, p := range replicas {
			if line = p.Logged(t, want); line != nil {
				return true
			}
		}
		return false
	})
	return line
}

// continues reports a consumer span that carries on a publication's trace.
func continues(t *testing.T, consumer, publication Span) {
	t.Helper()
	if consumer.TraceID != publication.TraceID || consumer.ParentID != publication.SpanID {
		t.Errorf("%s of %s does not continue %s: trace %s parent %s, want %s %s", consumer.Name, consumer.Service,
			publication.Name, consumer.TraceID, consumer.ParentID, publication.TraceID, publication.SpanID)
	}
}

// TestPurchaseTrace follows one purchase from the reserve request to the
// notification by its correlation and business IDs.
func TestPurchaseTrace(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	env := map[string][]string{}
	for _, name := range []string{"gateway", "catalog", "inventory", "checkout", "notification"} {
		env[name] = receiver.Env()
	}
	env["checkout"] = append(receiver.Env(), "MOCK_PAYMENT_PROFILE=success")
	sys := StartSystem(t, s, env)
	gw := sys.Gateway.URL
	user := EvalSetup(t, gw, "s1", "p1", 10, 1)[0]

	held := Reserve(t, gw, user.Token, "", reserveBody("s1", "p1", 1), 200, "")
	const trail = "purchase-39"
	if status, _ := send(t, "POST", gw+"/api/checkout", map[string]string{"Authorization": "Bearer " + user.Token,
		"Idempotency-Key": "traced", "X-Correlation-ID": trail, "Content-Type": "application/json"},
		checkoutBody(held.ReservationID)); status != 200 {
		t.Fatalf("checkout: %d", status)
	}
	order := Checkout(t, gw, user.Token, "traced", checkoutBody(held.ReservationID), 200, "")

	reserved := awaitLine(t, sys.Inventories, map[string]any{"message": "request", "reservation_id": held.ReservationID, "route": "/api/cart/reserve"})
	reserveID, _ := reserved["correlation_id"].(string)
	checkedOut := awaitLine(t, sys.Checkouts, map[string]any{"message": "request", "correlation_id": trail, "order_id": order.ID})
	received := awaitLine(t, sys.Checkouts, map[string]any{"message": "request", "route": webhookRoute, "order_id": order.ID})
	for _, key := range []string{"payment_id", "payment_attempt_id"} {
		if received[key] == nil {
			t.Errorf("webhook log has no %s: %v", key, received)
		}
	}
	awaitLine(t, sys.Checkouts, map[string]any{"message": "order confirmed", "order_id": order.ID, "correlation_id": trail})
	awaitLine(t, sys.Workers, map[string]any{"message": "notification delivered", "order_id": order.ID, "correlation_id": trail})

	// The reservation's event starts a trace of its own, which both its
	// consumers carry on.
	awaitSpan(t, receiver, "inventory", "POST /api/cart/reserve", map[string]string{"reservation_id": held.ReservationID})
	stock := awaitSpan(t, receiver, "inventory", "publish inventory.events",
		map[string]string{"reservation_id": held.ReservationID, "correlation_id": reserveID, "event_type": "StockReserved"})
	if stock.ParentID != "" || stock.TraceID == reserved["trace_id"] {
		t.Errorf("publication did not start its own trace: %+v", stock)
	}
	for _, consumer := range []string{"catalog", "checkout"} {
		continues(t, awaitSpan(t, receiver, consumer, "process inventory.stream", map[string]string{"event_id": stock.Attributes["event_id"]}), stock)
	}
	webhook := awaitSpan(t, receiver, "checkout", "POST "+webhookRoute, map[string]string{"order_id": order.ID})
	if webhook.Attributes["payment_id"] == "" || webhook.Attributes["payment_attempt_id"] == "" || webhook.TraceID == checkedOut["trace_id"] {
		t.Errorf("webhook span: %+v", webhook)
	}
	confirmed := awaitSpan(t, receiver, "checkout", "publish checkout.events",
		map[string]string{"order_id": order.ID, "correlation_id": trail, "event_type": "OrderConfirmed"})
	continues(t, awaitSpan(t, receiver, "notification", "notification.ingest", map[string]string{"order_id": order.ID}), confirmed)

	t.Run("a message without trace headers is consumed", func(t *testing.T) {
		other := uuid.New()
		body, _ := makeConfirmedEvent(t, other, uuid.New(), "Milk", 1, 100, "headerless")
		publishNotificationEvent(t, s, "order.confirmed", body)
		ingested := awaitSpan(t, receiver, "notification", "notification.ingest", map[string]string{"order_id": other.String()})
		if ingested.ParentID != "" {
			t.Errorf("span has a parent: %+v", ingested)
		}
		awaitLine(t, sys.Workers, map[string]any{"message": "notification delivered", "order_id": other.String(), "correlation_id": "headerless"})
	})

	t.Run("a webhook caller cannot choose its trace", func(t *testing.T) {
		const forged = "4bf92f3577b34da6a3ce929d0e0e4736"
		for i, c := range []struct {
			secret string
			status int
		}{{"not-the-secret", 401}, {webhookSecret, 200}} {
			order := uuid.NewString()
			body := fmt.Sprintf(`{"event_id":"traced-%d","event_type":"payment.succeeded","order_id":%q,"payment_id":"p",`+
				`"payment_attempt_id":%q,"amount":1,"currency":"INR","occurred_at":"2020-01-01T00:00:00Z"}`, i, order, uuid.NewString())
			status, _ := send(t, http.MethodPost, gw+webhookRoute, map[string]string{
				"Content-Type": "application/json", "X-Signature": signature(body, c.secret, time.Now()),
				"traceparent": "00-" + forged + "-00f067aa0ba902b7-01", "X-Correlation-ID": fmt.Sprintf("forged-%d", i),
			}, body)
			if status != c.status {
				t.Fatalf("webhook: %d, want %d", status, c.status)
			}
			span := awaitSpan(t, receiver, "checkout", "POST "+webhookRoute, map[string]string{"correlation_id": fmt.Sprintf("forged-%d", i)})
			if (span.Attributes["order_id"] == order) != (c.status == 200) {
				t.Errorf("status %d: span tied to %q", c.status, span.Attributes["order_id"])
			}
		}
		if slices.ContainsFunc(receiver.Spans(), func(s Span) bool { return strings.EqualFold(s.TraceID, forged) }) {
			t.Error("a caller's trace was continued")
		}
	})
}
