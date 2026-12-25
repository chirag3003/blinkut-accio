package integration

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// TestPublicContract makes one Customer's calls to every operation of
// docs/openapi.yaml, successful and refused, and has the services publish every
// event type of docs/events.schema.json. All of them are validated.
func TestPublicContract(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t)
	pool, gw := rs.Pool, rs.GW
	rs.Inventory.Restart(t, "INVENTORY_HEARTBEAT_INTERVAL=200ms", "CATALOG_URL="+rs.Catalog.URL)
	rs.Gateways[0].Restart(t, "MOCK_OTP_ENABLED=true", "MOCK_OTP_CODE=123456", "ALLOWED_ORIGIN="+testAllowedOrigin)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "2", "-units", "10")

	seen := map[string]map[int]bool{}
	// call sends one request and returns the validated response.
	call := func(method, path, token, body string, want int, headers ...string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, gw+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for i := 0; i < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		resp, err := checkoutClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want {
			t.Fatalf("%s %s: HTTP %d, want %d: %s", method, path, resp.StatusCode, want, raw)
		}
		operation := validateLive(t, resp, raw)
		if seen[operation] == nil {
			seen[operation] = map[int]bool{}
		}
		seen[operation][resp.StatusCode] = true
		return raw
	}
	field := func(raw []byte, name string) string {
		t.Helper()
		var object map[string]any
		if err := json.Unmarshal(raw, &object); err != nil {
			t.Fatal(err)
		}
		value, _ := object[name].(string)
		if value == "" {
			t.Fatalf("no %s in %s", name, raw)
		}
		return value
	}

	// Guest routes.
	const here = "lat=12.9716&lng=77.5946"
	call("GET", "/healthz", "", "", 200)
	call("GET", "/healthz/catalog", "", "", 200)
	call("GET", "/.well-known/jwks.json", "", "", 200)
	call("GET", "/api/locations", "", "", 200)
	call("GET", "/api/categories", "", "", 200)
	call("GET", "/api/products?"+here, "", "", 200)
	call("GET", "/api/products", "", "", 400)
	call("GET", "/api/products/product-01?"+here, "", "", 200)
	call("GET", "/api/products/unknown", "", "", 404)
	call("GET", "/api/stores/store-001/products", "", "", 200)
	call("GET", "/api/stores/store-001/products?page=0", "", "", 400)

	// Sign-in and sessions.
	call("POST", "/api/auth/otp/request", "", `{"phone":"1"}`, 400)
	challenge := field(call("POST", "/api/auth/otp/request", "", `{"phone":"+919800000301"}`, 200), "challenge_id")
	call("POST", "/api/auth/otp/request", "", `{"phone":"+919800000301"}`, 429) // Within the cooldown.
	call("POST", "/api/auth/otp/verify", "", `{"challenge_id":"`+challenge+`","otp":"000000"}`, 401)
	call("POST", "/api/auth/otp/verify", "", `{"challenge_id":"`+challenge+`","otp":"1"}`, 400)
	token := field(call("POST", "/api/auth/otp/verify", "", `{"challenge_id":"`+challenge+`","otp":"123456"}`, 200), "access_token")
	call("POST", "/api/auth/refresh", "", "", 403)
	call("POST", "/api/auth/refresh", "", "", 401, "Origin", testAllowedOrigin)
	_, body := doJSON(t, gw+"/api/auth/otp/request", `{"phone":"+919800000302"}`)
	resp, _ := doJSON(t, gw+"/api/auth/otp/verify", `{"challenge_id":"`+field(body, "challenge_id")+`","otp":"123456"}`)
	call("POST", "/api/auth/refresh", "", "", 200, "Origin", testAllowedOrigin, "Cookie", findCookie(resp, "refresh_token").String())
	call("POST", "/api/auth/logout-all", "", "", 401)
	call("POST", "/api/auth/logout-all", signInMockOTP(t, gw, "+919800000303"), "", 204)

	// The signed-in Customer edits, revalidates and cancels a reservation.
	call("POST", "/api/eval/setup", "", `{"store_id":"s1","product_id":"milk","stock":5,"users":1}`, 200)
	call("POST", "/api/eval/setup", "", `{}`, 400)
	call("POST", "/api/cart/reserve", "", reserveBody("s1", "milk", 1), 401)
	call("POST", "/api/cart/reserve", token, `{}`, 400)
	call("POST", "/api/cart/reserve", token, reserveBody("s1", "milk", 6), 409)
	reservation := field(call("POST", "/api/cart/reserve", token, reserveBody("s1", "milk", 2), 200), "reservation_id")
	call("GET", "/api/cart", "", "", 401)
	call("GET", "/api/cart", token, "", 200)
	call("PATCH", "/api/cart/reservations/"+reservation, token, `{"qty":0}`, 400)
	call("PATCH", "/api/cart/reservations/"+reservation, token, `{"qty":6}`, 409)
	call("PATCH", "/api/cart/reservations/"+reservation, token, `{"qty":3}`, 200)
	call("POST", "/api/cart/revalidate", token, `{}`, 400)
	call("POST", "/api/cart/revalidate", token, `{"latitude":12.9716,"longitude":77.5946}`, 200) // s1 delivers nowhere.
	reservation = field(call("POST", "/api/cart/reserve", token, reserveBody("s1", "milk", 2), 200), "reservation_id")
	call("DELETE", "/api/cart/reservations/"+reservation, token, "", 204)
	call("PATCH", "/api/cart/reservations/"+reservation, token, `{"qty":1}`, 409)
	call("DELETE", "/api/cart/reservations/nonsense", token, "", 400)

	// A purchase, and the refusals around it.
	reservation = field(call("POST", "/api/cart/reserve", token, reserveBody("s1", "milk", 2), 200), "reservation_id")
	call("POST", "/api/checkout", token, checkoutBody(reservation), 400)
	call("POST", "/api/checkout", token, checkoutBody("00000000-0000-0000-0000-000000000001"), 404, "Idempotency-Key", "none")
	order := field(call("POST", "/api/checkout", token, checkoutBody(reservation), 200, "Idempotency-Key", "buy"), "id")
	call("DELETE", "/api/cart/reservations/"+reservation, token, "", 409)
	call("GET", "/api/orders/"+order, "", "", 401)
	call("GET", "/api/orders/"+reservation, token, "", 404)
	call("GET", "/api/orders/"+order, token, "", 200)
	paid := attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded")
	call("POST", "/api/payments/webhook", "", paid, 401)
	call("POST", "/api/payments/webhook", "", paid, 200, "X-Signature", signature(paid, webhookSecret, time.Now()))
	waitForOrder(t, gw, EvalUser{Token: token}, order, "CONFIRMED", "SUCCEEDED", "NONE")
	call("GET", "/api/orders/"+order, token, "", 200)
	call("POST", "/api/auth/logout", token, "", 204)
	call("GET", "/api/cart", token, "", 401)

	// The other ways an order ends, for the events that only they publish.
	u, failedHold, cancelled := rs.failed(t, "bread")
	rs.cancel(t, u, failedHold)
	waitForOrder(t, gw, u, cancelled, "CANCELLED", "FAILED", "NONE")
	u, lateHold, late := rs.buy(t, "eggs")
	endHold(t, rs.CheckoutStack, lateHold, late)
	waitForOrder(t, gw, u, late, "EXPIRED", "TIMED_OUT", "NONE")
	sendEvent(t, gw, attemptEvent(t, rs.CheckoutStack, late, 1, "payment.succeeded"))
	waitForOrder(t, gw, u, late, "REFUND_PENDING", "SUCCEEDED", "PENDING")
	sendEvent(t, gw, attemptEvent(t, rs.CheckoutStack, late, 1, "refund.succeeded"))
	waitForOrder(t, gw, u, late, "REFUNDED", "SUCCEEDED", "REFUNDED")
	mustRunCommand(t, s, "restock", "-store", "s1", "-product", "eggs", "-qty", "1")

	doc, err := openAPI()
	if err != nil {
		t.Fatal(err)
	}
	for path, item := range doc["paths"].(map[string]any) {
		for method, operation := range item.(map[string]any) {
			if method == "parameters" {
				continue
			}
			responses := operation.(map[string]any)["responses"].(map[string]any)
			name := strings.ToUpper(method) + " " + path
			success := http.StatusOK
			if responses["200"] == nil {
				success = http.StatusNoContent
			}
			if !seen[name][success] {
				t.Errorf("%s was not answered with %d", name, success)
			}
		}
	}

	// ReadStream validates each event. Everything below was published last.
	restocked := CheckStock(t, pool, "s1", "eggs", 6).Version
	published := map[string]bool{}
	for _, stream := range [][]events.Envelope{
		ReadStream(t, s, "inventory.stream", 15*time.Second, StockVersion("s1", "eggs", restocked)),
		ReadStream(t, s, "checkout.stream", 15*time.Second, OrderVersion(late, 4)),
		ReadStream(t, s, "catalog.stream", 15*time.Second, ProductVersion("eggs", 1)),
	} {
		for _, event := range stream {
			published[event.EventType] = true
		}
	}
	if got, want := slices.Sorted(maps.Keys(published)), eventTypes(t); !slices.Equal(got, want) {
		t.Fatalf("published event types %v, the schema has %v", got, want)
	}
}

// eventTypes lists the event types that docs/events.schema.json defines.
func eventTypes(t *testing.T) []string {
	t.Helper()
	raw, err := jsonschema.UnmarshalJSON(strings.NewReader(readFile(t, "../../docs/events.schema.json")))
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	var walk func(node any)
	walk = func(node any) {
		switch node := node.(type) {
		case map[string]any:
			if kind, ok := node["event_type"].(map[string]any); ok {
				if one, ok := kind["const"].(string); ok {
					types = append(types, one)
				}
				several, _ := kind["enum"].([]any)
				for _, one := range several {
					types = append(types, one.(string))
				}
			}
			for _, child := range node {
				walk(child)
			}
		case []any:
			for _, child := range node {
				walk(child)
			}
		}
	}
	walk(raw)
	slices.Sort(types)
	return types
}
