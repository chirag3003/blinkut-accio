package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Flow 07 §§7.7–7.8, with the link to Inventory cut. The counting rules, the
// window and the probes are covered in internal/resilience.

// changed reports whether a process logged that a circuit changed to a state.
func changed(t *testing.T, p *Process, operation, state string) bool {
	for line := range bytes.Lines(p.Logs(t)) {
		if bytes.Contains(line, []byte(`"circuit breaker changed state"`)) &&
			bytes.Contains(line, []byte(`"dependency":"inventory","operation":"`+operation+`"`)) &&
			bytes.Contains(line, []byte(`"to":"`+state+`"`)) {
			return true
		}
	}
	return false
}

// cut loses every command of one kind before Inventory sees it.
func cut(l *InventoryLink, action string) {
	l.Intercept(func(c Command) *httptest.ResponseRecorder {
		if c.Action == action {
			return nil
		}
		return c.Forward()
	})
}

func TestCheckoutBreakers(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "BREAKER_CONSECUTIVE_FAILURES=3",
		"PAYMENT_RETRY_BASE=100ms", "PAYMENT_RETRY_CAP=200ms")
	gw, checkout := cs.Gateways[0].URL, cs.Checkouts[0]
	users := EvalSetup(t, gw, "s1", "milk", 10, 3)
	hold := func(u EvalUser) string {
		return Reserve(t, gw, u.Token, "", reserveBody("s1", "milk", 2), 200, "").ReservationID
	}

	first := hold(users[0])
	paid := Checkout(t, gw, users[0].Token, "paid", checkoutBody(first), 200, "").ID
	cut(link, "confirm")
	body := manualSuccess(t, cs, paid)
	postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	Eventually(t, 10*time.Second, func() bool { return changed(t, checkout, "confirm", "open") })
	calls := len(link.Seen("confirm", first))

	// Binding has its own circuit.
	Checkout(t, gw, users[1].Token, "bound", checkoutBody(hold(users[1])), 200, "")
	if status := GetOrder(t, gw, users[0].Token, paid, 200, "").OrderStatus; status != "PENDING" {
		t.Fatalf("captured order while confirmation is cut: %s", status)
	}
	if now := len(link.Seen("confirm", first)); now != calls {
		t.Fatalf("an open circuit made %d calls", now-calls)
	}

	link.Intercept(nil)
	Eventually(t, 20*time.Second, func() bool {
		return GetOrder(t, gw, users[0].Token, paid, 200, "").OrderStatus == "CONFIRMED"
	})
	expectOrderEvents(t, cs, paid, "OrderCreated OrderConfirmed") // No failure, no refund.

	// An open bind circuit leaves the checkout to be finished with its key.
	cut(link, "bind")
	third := hold(users[2])
	Eventually(t, 10*time.Second, func() bool {
		Checkout(t, gw, users[2].Token, "late", checkoutBody(third), 503, "SERVICE_UNAVAILABLE")
		return changed(t, checkout, "bind", "open")
	})
	calls = len(link.Seen("bind", third))
	Checkout(t, gw, users[2].Token, "late", checkoutBody(third), 503, "SERVICE_UNAVAILABLE")
	if now := len(link.Seen("bind", third)); now != calls {
		t.Fatalf("an open circuit made %d calls", now-calls)
	}
	link.Intercept(nil)
	var late CheckoutResult
	Eventually(t, 20*time.Second, func() bool {
		res, err := TryCheckout(t.Context(), gw, users[2].Token, "late", checkoutBody(third))
		late = res
		return err == nil && res.Status == 200
	})
	expectOrderEvents(t, cs, late.ID, "OrderCreated")
}

func TestGatewayBreakers(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1)
	gateway := cs.Gateways[0]
	gateway.Restart(t, "INVENTORY_URL="+link.URL, "BREAKER_CONSECUTIVE_FAILURES=3")
	gw := gateway.URL
	users := EvalSetup(t, gw, "s1", "eggs", 1, 2)
	body := reserveBody("s1", "eggs", 1)
	sent := func() int { return len(link.Seen("reserve", "cart")) }

	// A lost response is sent once; the keyed retry finds the committed hold.
	link.Intercept(func(c Command) *httptest.ResponseRecorder {
		c.Forward()
		return nil
	})
	Reserve(t, gw, users[0].Token, "eggs-key", body, 503, "SERVICE_UNAVAILABLE")
	if sent() != 1 {
		t.Fatalf("%d attempts", sent())
	}
	link.Intercept(nil)
	Reserve(t, gw, users[0].Token, "eggs-key", body, 200, "")
	if stock := CheckStock(t, cs.Pool, "s1", "eggs", 1); stock.Reserved != 1 {
		t.Fatalf("stock: %+v", stock)
	}

	// Sold out is an answer, not a failure.
	for range 5 {
		Reserve(t, gw, users[1].Token, "", body, 409, "INSUFFICIENT_STOCK")
	}

	cut(link, "reserve")
	for range 3 {
		Reserve(t, gw, users[1].Token, "", body, 503, "SERVICE_UNAVAILABLE")
	}
	before := sent()
	Reserve(t, gw, users[1].Token, "", body, 503, "SERVICE_UNAVAILABLE")
	if sent() != before || !changed(t, gateway, "reservations", "open") {
		t.Fatalf("an open circuit made %d calls", sent()-before)
	}
	// A location change also changes the cart, so it shares the circuit.
	if res, err := tryRevalidate(t.Context(), gw, users[0].Token, awayBody); err != nil || res.Status != 503 {
		t.Fatalf("revalidate through an open circuit: %d %s (%v)", res.Status, res.Body, err)
	}
	// Cart reads go to the same service through their own circuit.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gw+"/api/cart", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+users[0].Token)
	resp, err := reserveClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("cart read: %d", resp.StatusCode)
	}

	link.Intercept(nil)
	Eventually(t, 20*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, users[1].Token, "", body)
		return err == nil && res.Status == 409
	})
	// The one probe settles nothing: two more close the circuit.
	for range 2 {
		Reserve(t, gw, users[1].Token, "", body, 409, "INSUFFICIENT_STOCK")
	}
	if !changed(t, gateway, "reservations", "closed") {
		t.Fatal("not closed by three probes")
	}
}

// Flow 07 §7.9: without Redis, discovery is off and store listings still work.
// Both are Catalog reads, behind one circuit. Work that needs no session goes
// on: a captured payment is confirmed and an overdue Reservation expires.
func TestDiscoveryUnavailableKeepsCatalogReadsOpen(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual")
	gateway := cs.Gateways[0]
	// The rate limiter also waits for a hung Redis before it falls back.
	gateway.Restart(t, "RATE_LIMIT_STORE_TIMEOUT=100ms")
	gw := gateway.URL
	users := EvalSetup(t, gw, "s1", "rice", 5, 2)
	hold := func(u EvalUser) string {
		return Reserve(t, gw, u.Token, "", reserveBody("s1", "rice", 2), 200, "").ReservationID
	}
	order := Checkout(t, gw, users[0].Token, "rice", checkoutBody(hold(users[0])), 200, "").ID
	overdue := hold(users[1])
	get := func(path string) (int, string) {
		t.Helper()
		resp, err := reserveClient.Get(gw + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}
	// More than the ten failures in a row that would open the circuit.
	listingSurvives := func() {
		t.Helper()
		for range 12 {
			for _, path := range []string{"/api/products?lat=12.9&lng=77.6", "/api/products/rice?lat=12.9&lng=77.6"} {
				if status, body := get(path); status != 503 || !strings.Contains(body, "SERVICE_UNAVAILABLE") {
					t.Fatalf("%s: %d %s", path, status, body)
				}
			}
		}
		if status, body := get("/api/stores/s1/products"); status != 200 {
			t.Fatalf("store listing: %d %s", status, body)
		}
	}

	s.KillDependency(t, "redis")
	listingSurvives()
	GetOrder(t, gw, users[0].Token, order, 503, "SERVICE_UNAVAILABLE")
	body := manualSuccess(t, cs, order)
	postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	sale := &Sale{Pool: cs.Pool}
	makeOverdue(t, sale, overdue)
	waitForStatus(t, sale, overdue, "EXPIRED")
	Eventually(t, 10*time.Second, func() bool {
		// Without Redis the Gateway refuses Customers, so ask Checkout itself.
		res, err := TryGetOrder(t.Context(), cs.Checkouts[0].URL, users[0].Token, order)
		return err == nil && res.OrderStatus == "CONFIRMED"
	})
	if stock := CheckStock(t, cs.Pool, "s1", "rice", 5); stock.Sold != 2 || stock.Available != 3 {
		t.Fatalf("stock: %+v", stock)
	}

	// A Redis that hangs is answered the same way, within Catalog's own limit.
	s.RestartDependency(t, "redis")
	s.docker(t, "pause", "redis")
	listingSurvives()
	s.docker(t, "unpause", "redis")
	for line := range bytes.Lines(gateway.Logs(t)) {
		if bytes.Contains(line, []byte(`"circuit breaker changed state"`)) && !bytes.Contains(line, []byte(`"dependency":"redis"`)) {
			t.Fatalf("a circuit to a service changed state: %s", line)
		}
	}
}
