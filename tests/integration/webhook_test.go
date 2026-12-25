package integration

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

const webhookSecret = "test-only-secret-for-signed-callbacks"

func signature(body, secret string, at time.Time) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", at.Unix(), body)
	return fmt.Sprintf("t=%d,v1=%x", at.Unix(), mac.Sum(nil))
}

func manualSuccess(t *testing.T, cs *CheckoutStack, orderID string) string {
	t.Helper()
	// Act as the external sender for a manual payment; its identifiers are
	// intentionally absent from customer responses.
	var attempt, payment string
	if err := cs.Pool.QueryRow(t.Context(), `SELECT payment_attempt_id::text, payment_id
		FROM checkout.mock_payments WHERE order_id=$1`, orderID).Scan(&attempt, &payment); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"event_id":%q, "event_type":"payment.succeeded",
		"order_id":%q,"payment_id":%q,"payment_attempt_id":%q,
		"amount":20000,"currency":"INR","occurred_at":"2020-01-01T00:00:00Z"}`,
		uuid.NewString(), orderID, payment, attempt)
}

func expectConfirmed(t *testing.T, cs *CheckoutStack, user EvalUser, order, product string) {
	t.Helper()
	Eventually(t, 8*time.Second, func() bool {
		o := GetOrder(t, cs.Gateways[0].URL, user.Token, order, 200, "")
		return o.OrderStatus == "CONFIRMED" && o.PaymentStatus == "SUCCEEDED" && o.ConfirmedAt != nil
	})
	events := OrderEvents(t, cs.Pool, order)
	if len(events) != 2 || events[1].EventType != "OrderConfirmed" || events[1].AggregateVersion != 2 {
		t.Fatalf("order events: %+v", events)
	}
	var data struct {
		Attempt string `json:"payment_attempt_id"`
		Amount  int64  `json:"amount"`
	}
	if json.Unmarshal(events[1].Data, &data) != nil || data.Attempt == "" || data.Amount != 20000 {
		t.Fatalf("unexpected confirmation: %s", events[1].Data)
	}
	if events := StockEvents(t, cs.Pool, "s1", product); len(events) != 3 || events[2].EventType != "StockConfirmed" {
		t.Fatalf("stock events: %+v", events)
	}
	if stock := CheckStock(t, cs.Pool, "s1", product, 5); stock.Available != 3 || stock.Sold != 2 || stock.Reserved != 0 {
		t.Fatalf("stock: %+v", stock)
	}
}

func TestWebhookConfirmation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 2, "MOCK_PAYMENT_PROFILE=manual")
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "cake", 5, 1)[0]
	r := Reserve(t, gw, u.Token, "", reserveBody("s1", "cake", 2), 200, "")
	order := Checkout(t, gw, u.Token, "buy-cake", checkoutBody(r.ReservationID), 200, "")
	body := manualSuccess(t, cs, order.ID)
	// A forged event with this same ID must not occupy the receipt.
	bad := strings.Replace(body, "20000", "19999", 1)
	postWebhook(t, gw, bad, "application/json", signature(body, webhookSecret, time.Now()), 401)
	// Hold the reservation lock through both acknowledgements. Neither
	// callback should wait for fulfilment, even across replicas.
	tx, err := cs.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	if _, err := tx.Exec(t.Context(), "SELECT id FROM inventory.reservations WHERE id=$1 FOR UPDATE", r.ReservationID); err != nil {
		t.Fatal(err)
	}
	for _, gateway := range cs.Gateways {
		postWebhook(t, gateway.URL, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	}
	if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "PENDING" {
		t.Fatalf("order confirmed before Inventory: %s", o.Body)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	expectConfirmed(t, cs, u, order.ID, "cake")
}

func TestConfirmationRecovery(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "PAYMENT_WORKER_INTERVAL=50ms", "SAGA_LEASE_DURATION=1s")
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "bread", 5, 1)[0]
	r := Reserve(t, gw, u.Token, "", reserveBody("s1", "bread", 2), 200, "")
	order := Checkout(t, gw, u.Token, "buy-bread", checkoutBody(r.ReservationID), 200, "")
	body := manualSuccess(t, cs, order.ID)

	ctx := t.Context()
	hold, err := cs.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx)
	if _, err := hold.Exec(ctx, "SELECT id FROM inventory.reservations WHERE id=$1 FOR UPDATE", r.ReservationID); err != nil {
		t.Fatal(err)
	}
	postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	Eventually(t, 5*time.Second, func() bool {
		o := GetOrder(t, gw, u.Token, order.ID, 200, "")
		return o.PaymentStatus == "SUCCEEDED" && o.OrderStatus == "PENDING"
	})

	// Allow the sale through only once we can prevent Checkout from
	// completing its local transaction. No lock queue ordering required.
	local, err := cs.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Rollback(ctx)
	if _, err := local.Exec(ctx, "SELECT id FROM checkout.orders WHERE id=$1 FOR UPDATE", order.ID); err != nil {
		t.Fatal(err)
	}
	if err := hold.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 5*time.Second, func() bool {
		return CheckStock(t, cs.Pool, "s1", "bread", 5).Sold == 2
	})
	cs.Checkouts[0].Kill(t)
	if _, err := local.Exec(ctx, "UPDATE inventory.reservations SET payment_deadline=now() WHERE id=$1", r.ReservationID); err != nil {
		t.Fatal(err)
	}
	if err := local.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	cs.Checkouts[0].Restart(t)
	cs.Gateways[0].Restart(t)
	expectConfirmed(t, cs, u, order.ID, "bread")
}

func TestWebhookMatching(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "PAYMENT_RETRY_BASE=100ms")
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "tea", 5, 1)[0]
	r := Reserve(t, gw, u.Token, "", reserveBody("s1", "tea", 2), 200, "")
	order := Checkout(t, gw, u.Token, "buy-tea", checkoutBody(r.ReservationID), 200, "")
	send := func(body string) {
		t.Helper()
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	}
	for i, field := range []string{"amount", "currency", "order_id", "payment_id", "payment_attempt_id"} {
		var e map[string]any
		original := manualSuccess(t, cs, order.ID)
		if err := json.Unmarshal([]byte(original), &e); err != nil {
			t.Fatal(err)
		}
		switch field {
		case "amount":
			e[field] = 100
		case "currency":
			e[field] = "USD"
		default:
			e[field] = uuid.NewString()
		}
		bad, _ := json.Marshal(e)
		send(string(bad))
		send(original) // Same event ID cannot replace the mismatch.
		Eventually(t, 3*time.Second, func() bool {
			return bytes.Count(cs.Checkouts[0].Logs(t), []byte(`"status":"DEAD_LETTER"`)) == i+1
		})
		if o := GetOrder(t, gw, u.Token, order.ID, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "PENDING" {
			t.Fatalf("mismatched %s advanced order: %s", field, o.Body)
		}
	}
	// Recreate the crash boundary after the provider has created its
	// payment but Checkout has yet to persist the returned identifier.
	if _, err := cs.Pool.Exec(t.Context(), `UPDATE checkout.payment_attempts SET provider_payment_id=NULL WHERE order_id=$1`, order.ID); err != nil {
		t.Fatal(err)
	}
	send(manualSuccess(t, cs, order.ID))
	Eventually(t, 3*time.Second, func() bool {
		return bytes.Contains(cs.Checkouts[0].Logs(t), []byte("provider association pending"))
	})
	if _, err := cs.Pool.Exec(t.Context(), `UPDATE checkout.payment_attempts a SET provider_payment_id=m.payment_id
		FROM checkout.mock_payments m WHERE m.payment_attempt_id=a.id AND a.order_id=$1`, order.ID); err != nil {
		t.Fatal(err)
	}
	expectConfirmed(t, cs, u, order.ID, "tea")
}

func postWebhook(t *testing.T, base, body, media, sig string, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/api/payments/webhook", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", media)
	req.Header.Set("X-Signature", sig)
	resp, err := checkoutClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != want {
		t.Fatalf("webhook: got %d, want %d (%v)", resp.StatusCode, want, err)
	}
	validateLive(t, resp, raw)
}

func TestWebhookProtection(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	co := s.Start(t, "checkout", "PAYMENT_WEBHOOK_SECRET="+webhookSecret)
	gw := s.Start(t, "gateway", "CHECKOUT_URL="+co.URL)
	const body = `{
	  "event_id":"evt_123", "event_type":"payment.succeeded", "payment_id":"pay_456",
	  "payment_attempt_id":"attempt_789","order_id":"ord_101",
	  "amount":9000, "currency":"INR", "occurred_at":"2020-01-01T00:00:00Z"
	}`
	const media = "application/json"
	now := time.Now()
	valid := signature(body, webhookSecret, now)
	s.KillDependency(t, "redis")
	postWebhook(t, gw.URL, strings.Repeat("x", 16385), media, valid, 413)
	postWebhook(t, gw.URL, body, "text/plain", valid, 415)
	for _, base := range []string{gw.URL, co.URL} {
		for _, bad := range []string{"", valid + "a", valid + ",v1=0", signature(body, "wrong", now),
			signature(body, webhookSecret, now.Add(-6*time.Minute)), signature(body, webhookSecret, now.Add(6*time.Minute))} {
			postWebhook(t, base, body, media, bad, 401)
		}
		postWebhook(t, base, body+" ", media, valid, 401)
		postWebhook(t, base, "{", media, valid, 401)
	}
	for _, bad := range []string{"{", "{}", strings.Replace(body, "payment.succeeded", "unknown", 1),
		strings.Replace(body, `"amount":9000,`, "", 1), strings.Replace(body, "9000", "-1", 1)} {
		postWebhook(t, gw.URL, bad, media, signature(bad, webhookSecret, now), 400)
	}
	postWebhook(t, gw.URL, body, media+"; charset=utf-8", valid, 200)
	postWebhook(t, gw.URL, body, media, valid, 200)
	if bytes.Contains(co.Logs(t), []byte(webhookSecret)) || bytes.Contains(gw.Logs(t), []byte(webhookSecret)) {
		t.Fatal("webhook secret logged")
	}
	s.KillDependency(t, "postgres")
	postWebhook(t, gw.URL, body, media, valid, 503)
	co.Stop(t)
	// Even when Checkout cannot be reached the Gateway rejects structural errors.
	postWebhook(t, gw.URL, strings.Repeat("x", 16385), media, valid, 413)
	postWebhook(t, gw.URL, body, "text/plain", valid, 415)
	postWebhook(t, gw.URL, body, media, valid+"a", 401)
	postWebhook(t, gw.URL, body, media, signature(body, webhookSecret, now.Add(6*time.Minute)), 401)
	postWebhook(t, gw.URL, body, media, valid, 503)
}
