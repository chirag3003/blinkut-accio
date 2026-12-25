package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"

	"github.com/jackc/pgx/v5/pgxpool"
)

// CheckoutStack is one Catalog, one Inventory, and n Checkout replicas, each
// behind its own Gateway.
type CheckoutStack struct {
	Catalog   *Process
	Inventory *Process
	Checkouts []*Process
	Gateways  []*Process
	Pool      *pgxpool.Pool
}

// StartCheckout starts Catalog, Inventory, and n Checkout+Gateway pairs.
// checkoutEnv is passed to every Checkout replica.
func StartCheckout(t *testing.T, s *Stack, replicas int, checkoutEnv ...string) *CheckoutStack {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	key, _, _ := WriteTestKeyPEM(t, s.dir, "checkout-key")
	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", append(InternalAuthEnv(), roomy...)...)
	cs := &CheckoutStack{Catalog: catalog, Inventory: inventory, Pool: pool}
	for range replicas {
		coEnv := slices.Concat(InternalAuthEnv(), roomy, []string{"INVENTORY_URL=" + inventory.URL}, checkoutEnv)
		checkout := s.Start(t, "checkout", coEnv...)
		gateway := s.Start(t, "gateway", slices.Concat(InternalAuthEnv(), roomy, []string{
			"CATALOG_URL=" + catalog.URL,
			"INVENTORY_URL=" + inventory.URL,
			"CHECKOUT_URL=" + checkout.URL,
			"EVAL_ENABLED=true",
			"JWT_SIGNING_KEY_ID=checkout-key",
			"JWT_SIGNING_KEY_FILE=" + key,
			"PROXY_TIMEOUT=15s",
			"RATE_LIMIT_CART_CHECKOUT_RATE=1000",
			"RATE_LIMIT_CART_CHECKOUT_BURST=1000",
			"RATE_LIMIT_ORDERS_RATE=1000",
			"RATE_LIMIT_ORDERS_BURST=1000",
		})...)
		jwks := "JWKS_URL=" + gateway.URL + "/.well-known/jwks.json"
		checkout.Restart(t, jwks, "GATEWAY_URL="+gateway.URL)
		cs.Checkouts = append(cs.Checkouts, checkout)
		cs.Gateways = append(cs.Gateways, gateway)
	}
	inventory.Restart(t, "JWKS_URL="+cs.Gateways[0].URL+"/.well-known/jwks.json")
	return cs
}

type CheckoutResult struct {
	Status int
	Header http.Header
	Body   string
	ID     string `json:"id"`
	Order  string `json:"status"`
	Code   string `json:"code"`
}

type OrderResponse struct {
	Status        int
	Header        http.Header
	Body          string
	Code          string  `json:"code"`
	ID            string  `json:"id"`
	OrderStatus   string  `json:"status"`
	ReservationID string  `json:"reservation_id"`
	StoreID       *string `json:"store_id"`
	ProductID     *string `json:"product_id"`
	Qty           *int64  `json:"qty"`
	UnitPrice     *int64  `json:"unit_price"`
	Amount        *int64  `json:"amount"`
	Currency      string  `json:"currency"`
	PaymentStatus string  `json:"payment_status"`
	RefundStatus  string  `json:"refund_status"`
	CreatedAt     string  `json:"created_at"`
	ConfirmedAt   *string `json:"confirmed_at"`
}

var checkoutClient = &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 256}}

func checkoutBody(reservationID string) string {
	return fmt.Sprintf(`{"reservation_id":%q}`, reservationID)
}

// TryCheckout is safe to call from any goroutine. key may be empty.
func TryCheckout(ctx context.Context, gatewayURL, token, key, body string) (CheckoutResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gatewayURL+"/api/checkout", bytes.NewBufferString(body))
	if err != nil {
		return CheckoutResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := checkoutClient.Do(req)
	if err != nil {
		return CheckoutResult{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return CheckoutResult{}, err
	}
	out := CheckoutResult{Status: resp.StatusCode, Header: resp.Header, Body: string(raw)}
	json.Unmarshal(raw, &out)
	return out, nil
}

// Checkout fails the test unless the response has the wanted status and code.
func Checkout(t *testing.T, gatewayURL, token, key, body string, status int, code string) CheckoutResult {
	t.Helper()
	res, err := TryCheckout(t.Context(), gatewayURL, token, key, body)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != status || res.Code != code {
		t.Fatalf("checkout %s (key=%q): want %d %q, got %d %s", body, key, status, code, res.Status, res.Body)
	}
	validateOpenAPIMessage(t, "/api/checkout", http.MethodPost, res.Status, res.Header, res.Body)
	return res
}

// TryGetOrder is safe to call from any goroutine.
func TryGetOrder(ctx context.Context, gatewayURL, token, orderID string) (OrderResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, gatewayURL+"/api/orders/"+orderID, nil)
	if err != nil {
		return OrderResponse{}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := checkoutClient.Do(req)
	if err != nil {
		return OrderResponse{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return OrderResponse{}, err
	}
	out := OrderResponse{Status: resp.StatusCode, Header: resp.Header, Body: string(raw)}
	json.Unmarshal(raw, &out)
	return out, nil
}

// GetOrder fails the test unless the response has the wanted status and code.
func GetOrder(t *testing.T, gatewayURL, token, orderID string, status int, code string) OrderResponse {
	t.Helper()
	res, err := TryGetOrder(t.Context(), gatewayURL, token, orderID)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != status || res.Code != code {
		t.Fatalf("get order %s: want %d %q, got %d %s", orderID, status, code, res.Status, res.Body)
	}
	validateOpenAPIMessage(t, "/api/orders/{id}", http.MethodGet, res.Status, res.Header, res.Body)
	return res
}

// OrderEvents returns the outbox records of one order in version order,
// each validated against docs/events.schema.json and its indexed metadata.
func OrderEvents(t *testing.T, pool *pgxpool.Pool, orderID string) []events.Envelope {
	t.Helper()
	rows, err := pool.Query(t.Context(), `
		SELECT payload, event_id::text, event_type, aggregate_version FROM checkout.outbox_events
		WHERE aggregate_type = 'order' AND aggregate_id = to_jsonb($1::text)
		ORDER BY aggregate_version`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []events.Envelope
	for rows.Next() {
		var payload []byte
		var id, kind string
		var version int64
		if err := rows.Scan(&payload, &id, &kind, &version); err != nil {
			t.Fatal(err)
		}
		ValidateEvent(t, payload)
		var env events.Envelope
		if err := json.Unmarshal(payload, &env); err != nil {
			t.Fatal(err)
		}
		if env.EventID.String() != id || env.EventType != kind || env.AggregateVersion != version {
			t.Fatalf("outbox columns disagree with envelope: %s", payload)
		}
		out = append(out, env)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
