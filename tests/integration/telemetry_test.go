package integration

import (
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"
)

// send makes one request with these headers and returns the answer's status
// and correlation ID.
func send(t *testing.T, method, url string, header map[string]string, body ...string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(strings.Join(body, "")))
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	resp, err := reserveClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header.Get("X-Correlation-ID")
}

// TestOutcomeCodes provokes each kind of answer through the Gateway and reads
// its code back from the log, the span and the metric of the request.
func TestOutcomeCodes(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	sale := StartSale(t, s, 1, append(receiver.Env(), append(admissions(1), "ENVIRONMENT=rehearsal")...)...)
	gateway := sale.Gateways[0]
	gateway.Restart(t, append(receiver.Env(), "ENVIRONMENT=rehearsal", "CART_READ_CONCURRENCY=1",
		"RATE_LIMIT_CATALOG_RATE=0.01", "RATE_LIMIT_CATALOG_BURST=1")...)
	gw := gateway.URL

	users := EvalSetup(t, gw, "s1", "scarce", 1, 2)
	won := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "scarce", 1), 200, "")
	Reserve(t, gw, users[1].Token, "", reserveBody("s1", "scarce", 1), 409, "INSUFFICIENT_STOCK")
	queue := flashSetup(t, sale, "s1", "flash", 10, 2)
	Reserve(t, gw, queue[0].Token, "", reserveBody("s1", "flash", 1), 200, "")
	Reserve(t, gw, queue[1].Token, "", reserveBody("s1", "flash", 1), 429, "WAITING_ROOM")
	send(t, "GET", gw+"/api/locations", nil)
	if status, _ := send(t, "GET", gw+"/api/locations", nil); status != 429 {
		t.Fatalf("second browse within the budget: %d", status)
	}

	// One cart read holds the only place while the table is locked.
	blocked := &CheckoutStack{Pool: sale.Pool}
	release := lockTable(t, blocked, "inventory.reservations")
	cart := map[string]string{"Authorization": "Bearer " + users[0].Token}
	held := make(chan int, 1)
	go func() {
		status, _ := send(t, "GET", gw+"/api/cart", cart)
		held <- status
	}()
	// The expiry sweeper waits for the table too, so ask the Gateway itself.
	Eventually(t, 10*time.Second, func() bool {
		return receiver.Total("gateway", "resilience.in_flight", map[string]string{"group": "cart_read"}) == 1
	})
	if status, _ := send(t, "GET", gw+"/api/cart", cart); status != 429 {
		t.Fatalf("cart read beyond the limit: %d", status)
	}
	release()
	if status := <-held; status != 200 {
		t.Fatalf("held cart read: %d", status)
	}

	t.Run("each code is on the log, span and metric", func(t *testing.T) {
		for code, status := range map[string]string{
			"OK": "200", "INSUFFICIENT_STOCK": "409", "WAITING_ROOM": "429",
			"RATE_LIMIT_EXCEEDED": "429", "SERVICE_OVERLOADED": "429",
		} {
			want := map[string]string{"outcome": code, "http.response.status_code": status}
			Eventually(t, 10*time.Second, func() bool {
				return receiver.Total("gateway", "http.server.request.duration", want) > 0 && receiver.Span("gateway", want)
			})
			line := gateway.Logged(t, map[string]any{"message": "request", "outcome": code})
			if line == nil {
				t.Fatalf("no request log with outcome %s", code)
			}
			for _, field := range []string{"correlation_id", "trace_id", "span_id"} {
				if text, _ := line[field].(string); text == "" {
					t.Errorf("%s request log has no %s: %v", code, field, line)
				}
			}
			if duration, ok := line["duration"].(float64); !ok || duration <= 0 || line["environment"] != "rehearsal" {
				t.Errorf("%s request log: %v", code, line)
			}
		}
		// Inventory decided the shortage and says so too.
		if sale.Inventories[0].Logged(t, map[string]any{"outcome": "INSUFFICIENT_STOCK"}) == nil {
			t.Error("Inventory did not record its refusal")
		}
	})

	t.Run("business IDs are in logs and never on metrics", func(t *testing.T) {
		want := map[string]any{"message": "request", "reservation_id": won.ReservationID}
		if sale.Inventories[0].Logged(t, want) == nil {
			t.Errorf("no log of reservation %s", won.ReservationID)
		}
		uuidShape := regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
		for _, p := range receiver.Points("http.server.request.duration") {
			for key, value := range p.Attributes {
				if strings.HasSuffix(key, "_id") || uuidShape.MatchString(value) {
					t.Errorf("metric label %s=%s", key, value)
				}
			}
		}
	})

	t.Run("a correlation ID is kept or replaced, and always returned", func(t *testing.T) {
		for _, c := range []struct {
			sent string
			kept bool
		}{{"support-4711", true}, {"", false}, {"has spaces", false}, {strings.Repeat("x", 129), false}} {
			for _, path := range []string{"/healthz", "/api/nothing"} {
				_, got := send(t, "GET", gw+path, map[string]string{"X-Correlation-ID": c.sent})
				if got == "" || (got == c.sent) != c.kept {
					t.Errorf("%s with %q: returned %q", path, c.sent, got)
				}
			}
		}
		if status, _ := send(t, "GET", gw+"/api/nothing", nil); status != 404 {
			t.Fatalf("unknown route: %d", status)
		}
		if gateway.Logged(t, map[string]any{"message": "request", "outcome": "NOT_FOUND"}) == nil {
			t.Error("unknown route has no outcome")
		}
	})
}

// TestTelemetryOutage buys while the collector hangs, and again while it is
// gone altogether.
func TestTelemetryOutage(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success")
	for _, p := range []*Process{cs.Gateways[0], cs.Inventory, cs.Checkouts[0], cs.Catalog} {
		p.Restart(t, receiver.Env()...)
	}
	gw := cs.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "p1", 10, 2)

	for i, fail := range []func(){receiver.Stall, receiver.Stop} {
		fail()
		started := time.Now()
		held := Reserve(t, gw, users[i].Token, "", reserveBody("s1", "p1", 1), 200, "")
		order := Checkout(t, gw, users[i].Token, "outage", checkoutBody(held.ReservationID), 200, "")
		if took := time.Since(started); took > 5*time.Second {
			t.Errorf("purchase %d took %s", i, took)
		}
		Eventually(t, 15*time.Second, func() bool {
			got, err := TryGetOrder(t.Context(), gw, users[i].Token, order.ID)
			return err == nil && got.OrderStatus == "CONFIRMED"
		})
	}
}
