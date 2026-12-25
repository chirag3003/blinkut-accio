package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
// with two replicas of every service behind balancers.
func TestCustomerJourney(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sys := StartSystem(t, s, map[string][]string{"checkout": {"MOCK_PAYMENT_PROFILE=success"}})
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
	sys.CheckLogs(t)
}
