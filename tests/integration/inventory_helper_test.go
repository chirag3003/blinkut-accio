package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// roomy keeps load and race tests clear of load shedding, which resilience_test.go
// covers. Later variables win, so a test can still set its own.
var roomy = []string{
	"RESERVATION_QUEUE_SIZE=10000", "RESERVATION_QUEUE_TIMEOUT=30s",
	"CHECKOUT_QUEUE_SIZE=10000", "CHECKOUT_QUEUE_TIMEOUT=30s",
	"ORDERS_QUEUE_SIZE=10000", "ORDERS_QUEUE_TIMEOUT=30s",
}

// Sale is one Catalog and n Inventory replicas, each behind its own Gateway
// because a Gateway forwards to a single Inventory address.
type Sale struct {
	Catalog               *Process
	Gateways, Inventories []*Process
	Pool                  *pgxpool.Pool
}

// StartSale starts the services needed to reserve. env is passed to every
// Inventory replica.
func StartSale(t *testing.T, s *Stack, replicas int, env ...string) *Sale {
	t.Helper()
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	key, _, _ := WriteTestKeyPEM(t, s.dir, "sale-key")
	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	sale := &Sale{Catalog: catalog, Pool: pool}
	for range replicas {
		inventory := s.Start(t, "inventory", slices.Concat(InternalAuthEnv(), roomy, []string{"CATALOG_URL=" + catalog.URL}, env)...)
		gateway := s.Start(t, "gateway", slices.Concat(InternalAuthEnv(), roomy, []string{
			"CATALOG_URL=" + catalog.URL, "INVENTORY_URL=" + inventory.URL, "EVAL_ENABLED=true",
			"JWT_SIGNING_KEY_ID=sale-key", "JWT_SIGNING_KEY_FILE=" + key, "PROXY_TIMEOUT=15s",
			"RATE_LIMIT_CART_CHECKOUT_RATE=1000", "RATE_LIMIT_CART_CHECKOUT_BURST=1000"})...)
		inventory.Restart(t, "JWKS_URL="+gateway.URL+"/.well-known/jwks.json")
		sale.Inventories = append(sale.Inventories, inventory)
		sale.Gateways = append(sale.Gateways, gateway)
	}
	return sale
}

type ReserveResult struct {
	Status        int
	Header        http.Header
	Body          string
	Code          string `json:"code"`
	ReservationID string `json:"reservation_id"`
}

var reserveClient = &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 256}}

// TryReserve is safe to call from any goroutine. key may be empty.
func TryReserve(ctx context.Context, gatewayURL, token, key, body string) (ReserveResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gatewayURL+"/api/cart/reserve", bytes.NewBufferString(body))
	if err != nil {
		return ReserveResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := reserveClient.Do(req)
	if err != nil {
		return ReserveResult{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return ReserveResult{}, err
	}
	out := ReserveResult{Status: resp.StatusCode, Header: resp.Header, Body: string(raw)}
	json.Unmarshal(raw, &out) // Fiber's own errors are plain text.
	return out, nil
}

// Reserve fails the test unless the response has the wanted status and code.
func Reserve(t *testing.T, gatewayURL, token, key, body string, status int, code string) ReserveResult {
	t.Helper()
	res, err := TryReserve(t.Context(), gatewayURL, token, key, body)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != status || res.Code != code {
		t.Fatalf("reserve %s: want %d %q, got %d %s", body, status, code, res.Status, res.Body)
	}
	validateOpenAPIMessage(t, "/api/cart/reserve", http.MethodPost, res.Status, res.Header, res.Body)
	return res
}

type Stock struct{ Total, Available, Reserved, Sold, Version int64 }

// CheckStock asserts the stock invariant and returns the counters. seeded is
// the quantity promised to Customers since the last setup or restock.
// End every concurrency test with it.
func CheckStock(t *testing.T, pool *pgxpool.Pool, storeID, productID string, seeded int64) Stock {
	t.Helper()
	var s Stock
	var held int64
	// One statement, so counters and holds come from the same snapshot.
	if err := pool.QueryRow(t.Context(), `
		SELECT total_stocked, available, reserved, sold, version,
		       (SELECT COALESCE(sum(qty), 0)::bigint FROM inventory.reservations r
		        WHERE r.store_id = s.store_id AND r.product_id = s.product_id
		          AND r.status IN ('ACTIVE', 'PAYMENT_PENDING'))
		FROM inventory.stocks s WHERE store_id = $1 AND product_id = $2`, storeID, productID,
	).Scan(&s.Total, &s.Available, &s.Reserved, &s.Sold, &s.Version, &held); err != nil {
		t.Fatal(err)
	}
	if s.Available < 0 || s.Reserved < 0 || s.Sold < 0 || s.Available+s.Reserved+s.Sold != s.Total {
		t.Fatalf("stock counters are inconsistent: %+v", s)
	}
	if s.Reserved != held {
		t.Fatalf("reserved counter is %d but live Reservations hold %d", s.Reserved, held)
	}
	if s.Reserved+s.Sold > seeded {
		t.Fatalf("oversold: %d reserved and %d sold of %d", s.Reserved, s.Sold, seeded)
	}
	return s
}

// StockEvents returns the outbox records of one stock row in version order,
// each validated against docs/events.schema.json and its indexed metadata.
func StockEvents(t *testing.T, pool *pgxpool.Pool, storeID, productID string) []events.Envelope {
	t.Helper()
	rows, err := pool.Query(t.Context(), `
		SELECT payload, event_id::text, event_type, aggregate_version FROM inventory.outbox_events
		WHERE aggregate_type = 'stock' AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)
		ORDER BY aggregate_version`, storeID, productID)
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

var (
	eventSchemaOnce sync.Once
	eventSchema     *jsonschema.Schema
	eventSchemaErr  error
)

func ValidateEvent(t *testing.T, payload []byte) {
	t.Helper()
	eventSchemaOnce.Do(func() {
		f, err := os.Open("../../docs/events.schema.json")
		if err != nil {
			eventSchemaErr = err
			return
		}
		defer f.Close()
		doc, err := jsonschema.UnmarshalJSON(f)
		if err != nil {
			eventSchemaErr = err
			return
		}
		c := jsonschema.NewCompiler()
		c.AssertFormat()
		if err := c.AddResource("events.schema.json", doc); err != nil {
			eventSchemaErr = err
			return
		}
		eventSchema, eventSchemaErr = c.Compile("events.schema.json")
	})
	if eventSchemaErr != nil {
		t.Fatal(eventSchemaErr)
	}
	event, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	if err := eventSchema.Validate(event); err != nil {
		t.Fatalf("event violates schema: %v\n%s", err, payload)
	}
}
