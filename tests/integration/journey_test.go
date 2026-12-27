package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// signIn signs one Customer in with a code and records what logs must not
// contain. address stands for the Customer's own network address.
func (sys *System) signIn(t *testing.T, phone, address string) (token, cookie string) {
	t.Helper()
	post := func(path, body string) (*http.Response, []byte) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, sys.Gateway.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-For", address)
		resp, err := checkoutClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: HTTP %d: %s (%v)", path, resp.StatusCode, raw, err)
		}
		validateLive(t, resp, raw)
		return resp, raw
	}
	var challenge otpChallengeResp
	_, raw := post("/api/auth/otp/request", fmt.Sprintf(`{"phone":%q}`, phone))
	if err := json.Unmarshal(raw, &challenge); err != nil {
		t.Fatal(err)
	}
	var session otpVerifyResp
	resp, raw := post("/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, challenge.ChallengeID, systemOTP))
	if err := json.Unmarshal(raw, &session); err != nil {
		t.Fatal(err)
	}
	return session.AccessToken, findCookie(resp, refreshCookie).Value
}

const refreshCookie = "refresh_token"

// TestCustomerJourney follows one Customer from sign-in to the notification,
// with two replicas of every service behind balancers, and then searches every
// log and export for what it must not contain.
func TestCustomerJourney(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	receiver := NewReceiver(t)
	env := map[string][]string{}
	for _, name := range []string{"gateway", "catalog", "inventory", "checkout", "notification"} {
		env[name] = receiver.Env()
	}
	env["checkout"] = append(receiver.Env(), "MOCK_PAYMENT_PROFILE=success")
	sys := StartSystem(t, s, env)
	gw := sys.Gateway.URL
	mustRunCommand(t, s, "seed", "-stores", "4", "-units", "400")
	const phone = "+919812345678"
	token, cookie := sys.signIn(t, phone, "203.0.113.7")
	sys.Secrets = append(sys.Secrets, token, cookie, phone[1:])

	// Browse near a locality until its stock is projected, and take the first
	// product's suggestion.
	var localities struct {
		Locations []struct{ Latitude, Longitude float64 }
	}
	status, body := getDiscovery(t, gw, "/api/locations")
	if err := json.Unmarshal(body, &localities); status != 200 || err != nil {
		t.Fatalf("localities: HTTP %d: %s", status, body)
	}
	var product listedProduct
	var latitude, longitude float64
	Eventually(t, 20*time.Second, func() bool {
		for _, at := range localities.Locations {
			latitude, longitude = at.Latitude, at.Longitude
			status, body := getDiscovery(t, gw, fmt.Sprintf("/api/products?lat=%v&lng=%v&in_stock=true", latitude, longitude))
			var page storeProducts
			if status == 200 && json.Unmarshal(body, &page) == nil && len(page.Products) > 0 {
				validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
				product = page.Products[0]
				return true
			}
		}
		return false
	})

	reserve := fmt.Sprintf(`{"product_id":%q,"qty":1,"latitude":%v,"longitude":%v}`, product.ID, latitude, longitude)
	var held ReserveResult
	Eventually(t, 10*time.Second, func() bool { // Until Inventory has the product's price.
		var err error
		held, err = TryReserve(t.Context(), gw, token, "journey", reserve)
		return err == nil && held.Status == 200
	})
	if !strings.Contains(held.Body, `"store_id":"`+product.StoreID+`"`) {
		t.Fatalf("reserved at another store than %s: %s", product.StoreID, held.Body)
	}
	// The customer names the checkout, to follow it to the notification.
	const trail = "journey-4711"
	status, _ = send(t, "POST", gw+"/api/checkout", map[string]string{"Authorization": "Bearer " + token,
		"Idempotency-Key": "journey-pay", "X-Correlation-ID": trail, "Content-Type": "application/json"},
		checkoutBody(held.ReservationID))
	if status != 200 {
		t.Fatalf("checkout: %d", status)
	}
	order := Checkout(t, gw, token, "journey-pay", checkoutBody(held.ReservationID), 200, "")
	Eventually(t, 15*time.Second, func() bool { // Some polls exceed the order rate limit.
		got, err := TryGetOrder(t.Context(), gw, token, order.ID)
		return err == nil && got.Status == 200 && got.OrderStatus == "CONFIRMED" && got.PaymentStatus == "SUCCEEDED"
	})
	pool := testPool(t, s)
	expectText(t, deliveredMessage(t, pool, order.ID, "OrderConfirmed"), order.ID)
	if sent := mockDeliveriesForOrder(t, pool, order.ID); len(sent) != 1 {
		t.Fatalf("want one notification, got %+v", sent)
	}
	CheckStock(t, pool, product.StoreID, product.ID, 5)

	// Private data sent where it does not belong.
	resp, _ := doRefresh(t, gw, &http.Cookie{Name: refreshCookie, Value: cookie}, []string{"http://localhost:3000"}, "")
	if resp.StatusCode != 200 {
		t.Fatalf("refresh: %s", resp.Status)
	}
	forged := "t=" + strconv.FormatInt(time.Now().Unix(), 10) + ",v1=" + strings.Repeat("ab", 32)
	payload := `{"event_id":"forged-event","payment_id":"forged-payment","phone":"` + phone + `"}`
	postWebhook(t, gw, payload, "application/json", forged, 401)
	send(t, "GET", gw+"/api/orders/"+token+"?phone="+phone, map[string]string{"Authorization": "Bearer " + token})
	send(t, "GET", gw+"/api/nothing/"+phone, nil)
	doLogout(t, gw+"/api/auth/logout", token, `{"otp":"`+systemOTP+`"}`, nil)
	sys.Secrets = append(sys.Secrets, "forged-payment")

	t.Run("one checkout is followed across services", func(t *testing.T) {
		Eventually(t, 10*time.Second, func() bool {
			for service, processes := range map[string][]*Process{"gateway": sys.Gateways, "checkout": sys.Checkouts, "inventory": sys.Inventories, "notification": sys.Workers} {
				if !slices.ContainsFunc(processes, func(p *Process) bool { return p.Logged(t, map[string]any{"correlation_id": trail}) != nil }) {
					t.Logf("%s has no line of the checkout yet", service)
					return false
				}
			}
			return true
		})
		for key, processes := range map[string][]*Process{"reservation_id": sys.Inventories, "order_id": sys.Workers, "event_id": sys.Workers, "payment_attempt_id": sys.Checkouts} {
			if !slices.ContainsFunc(processes, func(p *Process) bool {
				return slices.ContainsFunc(p.LogLines(t), func(line map[string]any) bool { return line[key] != nil })
			}) {
				t.Errorf("no line has a %s", key)
			}
		}
	})

	sys.CheckLogs(t)
	Eventually(t, 10*time.Second, func() bool {
		return receiver.Span("gateway", map[string]string{"http.route": "/api/auth/logout"}) && receiver.Span("checkout", map[string]string{"correlation_id": trail})
	})
	for _, text := range receiver.Texts() {
		if found := secretShapes.FindString(text); found != "" {
			t.Errorf("exported %q", found)
		}
		for i, secret := range sys.Secrets {
			if strings.Contains(text, secret) {
				t.Errorf("an export contains secret number %d", i)
			}
		}
	}
}
