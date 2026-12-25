package integration

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/rabbitmq"

	"github.com/google/uuid"
)

// Short budgets: a key is reported blocked after 1s, and a heartbeat or a
// quarantined event older than 4s degrades.
var (
	healthInventoryEnv = []string{"INVENTORY_HEARTBEAT_INTERVAL=200ms", "INVENTORY_HEARTBEAT_BLOCKED_AFTER=1s"}
	healthCatalogEnv   = "CATALOG_UNKNOWN_AFTER=4s"
)

const unknown = "UNKNOWN"

// noHealthExpiry is for tests of something else that stop Inventory, or
// quarantine an event, for longer than the default budget.
const noHealthExpiry = "CATALOG_UNKNOWN_AFTER=1h"

func TestOnlyTheBlockedStockKeyIsUnknown(t *testing.T) {
	s := NewStack(t)
	sale := StartSale(t, s, 1, healthInventoryEnv...)
	sale.Catalog.Restart(t, healthCatalogEnv)
	gw := sale.Gateways[0].URL
	milk := EvalSetup(t, gw, "s1", "milk", 8, 2)
	bread := EvalSetup(t, gw, "s1", "bread", 8, 1)
	EvalSetup(t, gw, "s2", "milk", 8, 1)
	healthy := func(t *testing.T, gateway string, keys ...[2]string) {
		t.Helper()
		for _, key := range keys {
			if got := availabilityOf(t, gateway, key[0], key[1]); got != "IN_STOCK" {
				t.Fatalf("%v is %q, want IN_STOCK", key, got)
			}
		}
	}
	for _, key := range [][2]string{{"s1", "milk"}, {"s1", "bread"}, {"s2", "milk"}} {
		waitForState(t, gw, key[0], key[1], "IN_STOCK")
	}

	t.Run("an event the relay cannot publish", func(t *testing.T) {
		pgExec(t, sale.Pool, `
			CREATE FUNCTION inventory.test_block_milk() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.aggregate_id = '{"store_id":"s1","product_id":"milk"}' THEN
					NEW.status = 'DEAD_LETTER';
				END IF;
				RETURN NEW;
			END $$;
			CREATE TRIGGER test_block_milk BEFORE INSERT ON inventory.outbox_events
				FOR EACH ROW EXECUTE FUNCTION inventory.test_block_milk()`)
		Reserve(t, gw, milk[0].Token, "", reserveBody("s1", "milk", 2), 200, "")
		waitForState(t, gw, "s1", "milk", unknown)
		healthy(t, gw, [2]string{"s1", "bread"}, [2]string{"s2", "milk"})

		status, body, err := getStoreListing(t, gw, "s1", "")
		if err != nil || status != http.StatusOK {
			t.Fatalf("listing: HTTP %d, %v", status, err)
		}
		validateOpenAPIResponse(t, "/api/stores/{storeId}/products", http.MethodGet, status, string(body))
		if bytes.Count(body, []byte(`"selling_price"`)) != 2 {
			t.Fatalf("want both products with their prices: %s", body)
		}
		if listing, err := storeListing(t, gw, "s1", "?in_stock=true"); err != nil || len(listing.Products) != 1 || listing.Products[0].ID != "bread" {
			t.Fatalf("in_stock=true keeps an unknown product: %+v, %v", listing, err)
		}
		Reserve(t, gw, milk[1].Token, "", reserveBody("s1", "milk", 2), 200, "")

		// A second replica, started during the blockage, agrees at once.
		replica := s.Start(t, "catalog", append(InternalAuthEnv(), healthCatalogEnv)...)
		other := s.Start(t, "gateway", "CATALOG_URL="+replica.URL).URL
		waitForState(t, other, "s1", "milk", unknown)
		healthy(t, other, [2]string{"s1", "bread"}, [2]string{"s2", "milk"})

		pgExec(t, sale.Pool, `DROP TRIGGER test_block_milk ON inventory.outbox_events;
			UPDATE inventory.outbox_events SET status = 'PENDING' WHERE status = 'DEAD_LETTER'`)
		// The quantity from before the blockage is never shown again.
		for _, gateway := range []string{gw, other} {
			Eventually(t, 10*time.Second, func() bool {
				listing, err := storeListing(t, gateway, "s1", "")
				if err != nil || len(listing.Products) != 2 {
					return false
				}
				p := listing.Products[1] // Sorted by name, then ID.
				if p.Availability == unknown {
					return false
				}
				if p.Availability != "LOW_STOCK" || p.RemainingQty == nil || *p.RemainingQty != 4 {
					t.Fatalf("after recovery: %+v", p)
				}
				return true
			})
		}
	})

	t.Run("a quarantined event", func(t *testing.T) {
		bad := bytes.Replace(stockPayload(t, "s1", "bread", 2, 1),
			[]byte(`"available_qty":1`), []byte(`"available_qty":-1`), 1)
		publishStock(t, s, bad)
		waitForState(t, gw, "s1", "bread", unknown)
		healthy(t, gw, [2]string{"s2", "milk"})
		WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 4)
		// The attempt goes through, and its event is the version that was lost.
		Reserve(t, gw, bread[0].Token, "", reserveBody("s1", "bread", 1), 200, "")
		waitForState(t, gw, "s1", "bread", "IN_STOCK")
	})

	t.Run("replaying a dead letter clears its key", func(t *testing.T) {
		// A valid payload stands for one quarantined before a handler repair.
		id, raw := uuid.NewString(), stockPayload(t, "s2", "milk", 2, 2)
		insertCatalogLetter(t, sale.Pool, id, 1_000_000, raw)
		waitForState(t, gw, "s2", "milk", unknown)
		mustRunCommand(t, s, "catalog", "dlq", "replay", "-source", "consumer", "-id", id)
		WaitForAvailability(t, gw, "s2", "milk", "LOW_STOCK", 2)
	})

	t.Run("a failure that names no stock key degrades everything", func(t *testing.T) {
		publishStock(t, s, []byte(`{"not":"an event"`))
		waitForState(t, gw, "s2", "milk", unknown)
		waitForState(t, gw, "s1", "bread", unknown)
	})
}

func TestHeartbeatsDegradeAndRecover(t *testing.T) {
	s := NewStack(t)
	sale := StartSale(t, s, 1, healthInventoryEnv...)
	sale.Catalog.Restart(t, healthCatalogEnv)
	gw := sale.Gateways[0].URL
	EvalSetup(t, gw, "s1", "milk", 8, 1)
	EvalSetup(t, gw, "s1", "bread", 8, 1)
	waitForState(t, gw, "s1", "milk", "IN_STOCK")
	waitForState(t, gw, "s1", "bread", "IN_STOCK")

	t.Run("a lost heartbeat degrades every key until it returns", func(t *testing.T) {
		sale.Inventories[0].Kill(t)
		waitForState(t, gw, "s1", "milk", unknown)
		waitForState(t, gw, "s1", "bread", unknown)
		sale.Inventories[0].Restart(t)
		waitForState(t, gw, "s1", "milk", "IN_STOCK")
		waitForState(t, gw, "s1", "bread", "IN_STOCK")
	})

	t.Run("Inventory names 100 of the blocked keys and flags the rest", func(t *testing.T) {
		pgExec(t, sale.Pool, `
			INSERT INTO inventory.outbox_events (event_id, aggregate_type, aggregate_id, aggregate_version,
				event_type, routing_key, payload, status, created_at)
			SELECT gen_random_uuid(), 'stock', jsonb_build_object('store_id', 'stuck', 'product_id', n::text), 7,
				'StockReserved', 'stock.reserved', '{}', 'DEAD_LETTER', now() - interval '1 minute'
			FROM generate_series(1, 101) n`)
		ReadStream(t, s, "inventory.stream", 20*time.Second, func(env events.Envelope) bool {
			var data events.InventoryHeartbeatData
			if env.AggregateType != events.HeartbeatAggregate {
				return false
			}
			if err := json.Unmarshal(env.Data, &data); err != nil {
				t.Fatal(err)
			}
			return data.Overflow && len(data.BlockedAggregates) == 100 &&
				data.BlockedAggregates[0].RequiredVersion == 7 && data.OldestUnpublishedAgeMS >= 60_000
		})
		waitForState(t, gw, "s1", "bread", unknown)
		pgExec(t, sale.Pool, `DELETE FROM inventory.outbox_events WHERE aggregate_id->>'store_id' = 'stuck'`)
		waitForState(t, gw, "s1", "bread", "IN_STOCK")
	})

	// From here on the test writes the heartbeats. They must not age out.
	sale.Inventories[0].Kill(t)
	sale.Catalog.Restart(t, noHealthExpiry)
	const base = 1_000_000
	blockedMilk := blockedKey{StoreID: "s1", ProductID: "milk", RequiredVersion: 2}

	t.Run("an old or replayed heartbeat clears nothing", func(t *testing.T) {
		publishStock(t, s, heartbeatPayload(t, base, time.Now(), false, blockedMilk))
		waitForState(t, gw, "s1", "milk", unknown)
		publishStock(t, s,
			heartbeatPayload(t, base-1, time.Now(), false),
			heartbeatPayload(t, base+1, time.Now().Add(-2*time.Hour), false),
			stockPayload(t, "s1", "bread", 2, 3)) // A sentinel: all were handled.
		WaitForAvailability(t, gw, "s1", "bread", "LOW_STOCK", 3)
		if got := availabilityOf(t, gw, "s1", "milk"); got != unknown {
			t.Fatalf("milk is %q", got)
		}
	})

	t.Run("a cleared source still needs the required version", func(t *testing.T) {
		publishStock(t, s, heartbeatPayload(t, base+2, time.Now(), false),
			stockPayload(t, "s1", "bread", 3, 2))
		WaitForAvailability(t, gw, "s1", "bread", "LOW_STOCK", 2)
		if got := availabilityOf(t, gw, "s1", "milk"); got != unknown {
			t.Fatalf("milk is %q before version 2", got)
		}
		publishStock(t, s, stockPayload(t, "s1", "milk", 2, 5))
		WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 5)

		// An entry from before the recovery, as a lost cache write leaves it.
		if err := testRedis(t, s).HSet(t.Context(), "catalog:stock:s1", "milk",
			`{"available_qty":8,"version":1}`).Err(); err != nil {
			t.Fatal(err)
		}
		if listing, err := storeListing(t, gw, "s1", ""); err != nil ||
			len(listing.Products) != 2 || listing.Products[1].Availability != "LOW_STOCK" {
			t.Fatalf("a stale entry was shown: %+v, %v", listing, err)
		}
	})

	t.Run("an overflowing report degrades every key", func(t *testing.T) {
		publishStock(t, s, heartbeatPayload(t, base+3, time.Now(), true, blockedMilk))
		waitForState(t, gw, "s1", "bread", unknown)
		publishStock(t, s, heartbeatPayload(t, base+4, time.Now(), false))
		WaitForAvailability(t, gw, "s1", "bread", "LOW_STOCK", 2)
		WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 5)
	})
}

type blockedKey struct {
	StoreID         string `json:"store_id"`
	ProductID       string `json:"product_id"`
	RequiredVersion int64  `json:"required_version"`
}

func heartbeatPayload(t *testing.T, version int64, at time.Time, overflow bool, blocked ...blockedKey) []byte {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"oldest_unpublished_age_ms": 0, "overflow": overflow,
		"blocked_aggregates": append([]blockedKey{}, blocked...),
	})
	if err != nil {
		t.Fatal(err)
	}
	return encodeStockEvent(t, events.Envelope{
		EventID: uuid.New(), EventType: "InventoryHeartbeat", SchemaVersion: 1, Producer: "inventory",
		AggregateType: "heartbeat", AggregateID: json.RawMessage(`"inventory"`), AggregateVersion: version,
		CorrelationID: uuid.NewString(), OccurredAt: at.UTC().Format(time.RFC3339Nano), Data: data,
	})
}

func availabilityOf(t *testing.T, gateway, storeID, productID string) string {
	t.Helper()
	listing, err := storeListing(t, gateway, storeID, "")
	if err != nil {
		return err.Error()
	}
	for _, p := range listing.Products {
		if p.ID == productID {
			if p.Availability == unknown && p.RemainingQty != nil {
				t.Fatalf("an unknown product has a quantity: %+v", p)
			}
			return p.Availability
		}
	}
	return ""
}

func waitForState(t *testing.T, gateway, storeID, productID, state string) {
	t.Helper()
	got := ""
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last state of %s/%s: %q, wanted %q", storeID, productID, got, state)
		}
	})
	Eventually(t, 12*time.Second, func() bool {
		got = availabilityOf(t, gateway, storeID, productID)
		return got == state
	})
}

func TestNearbyProductsAndUnknownStock(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	mustRunCommand(t, s, "seed", "-stores", "1", "-products", "3", "-units", "3")
	pgExec(t, testPool(t, s), `
		INSERT INTO catalog.stores (id, name, latitude, longitude, service_radius_m) VALUES
			('s1', 'Near', 12.9800, 77.6000, 3000), ('s4', 'Further', 12.9500, 77.6400, 7000)`)
	catalog := s.Start(t, "catalog", append(InternalAuthEnv(), noHealthExpiry)...)
	gateway := s.Start(t, "gateway", "CATALOG_URL="+catalog.URL).URL
	// No Inventory runs here, and Catalog declares the topology in the background.
	conn, err := rabbitmq.Open(s.RabbitMQURL, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := rabbitmq.Declare(conn); err != nil {
		t.Fatal(err)
	}
	publishStock(t, s, stockPayload(t, "s1", "product-01", 1, 8),
		stockPayload(t, "s4", "product-01", 1, 3), stockPayload(t, "s4", "product-02", 1, 0))

	const nearby = "/api/products?lat=12.9716&lng=77.5946"
	// want waits for each product to read "store availability", "-" for no store.
	want := func(query string, expected map[string]string) {
		t.Helper()
		var body []byte
		got := map[string]string{}
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("last nearby listing, wanted %v: %s", expected, body)
			}
		})
		Eventually(t, 10*time.Second, func() bool {
			var status int
			status, body = getDiscovery(t, gateway, nearby+query)
			var listing struct {
				Products []struct {
					ID           string  `json:"id"`
					StoreID      *string `json:"store_id"`
					Availability string  `json:"availability"`
					RemainingQty *int64  `json:"remaining_qty"`
				} `json:"products"`
			}
			if status != http.StatusOK || json.Unmarshal(body, &listing) != nil {
				return false
			}
			validateOpenAPIResponse(t, "/api/products", http.MethodGet, status, string(body))
			clear(got)
			for _, p := range listing.Products {
				store := "-"
				if p.StoreID != nil {
					store = *p.StoreID
				}
				if p.Availability == unknown && p.RemainingQty != nil {
					t.Fatalf("an unknown product has a quantity: %s", body)
				}
				got[p.ID] = store + " " + p.Availability
			}
			return maps.Equal(got, expected)
		})
	}
	// details waits for one product's page to read the same way.
	details := func(id, expected string) {
		t.Helper()
		var body []byte
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("last details of %s, wanted %q: %s", id, expected, body)
			}
		})
		Eventually(t, 10*time.Second, func() bool {
			var status int
			status, body = getDiscovery(t, gateway, "/api/products/"+id+"?"+browseAt)
			var p struct {
				StoreID      *string `json:"store_id"`
				Availability string  `json:"availability"`
				RemainingQty *int64  `json:"remaining_qty"`
			}
			if status != http.StatusOK || json.Unmarshal(body, &p) != nil {
				return false
			}
			validateOpenAPIResponse(t, "/api/products/{id}", http.MethodGet, status, string(body))
			if p.Availability == unknown && p.RemainingQty != nil {
				t.Fatalf("an unknown product has a quantity: %s", body)
			}
			store := "-"
			if p.StoreID != nil {
				store = *p.StoreID
			}
			return store+" "+p.Availability == expected
		})
	}
	want("", map[string]string{"product-01": "s1 IN_STOCK", "product-02": "- OUT_OF_STOCK"})
	details("product-01", "s1 IN_STOCK")

	// Stock known elsewhere is suggested ahead of an unknown nearer store.
	near := blockedKey{StoreID: "s1", ProductID: "product-01", RequiredVersion: 2}
	publishStock(t, s, heartbeatPayload(t, 1, time.Now(), false, near))
	want("", map[string]string{"product-01": "s4 LOW_STOCK", "product-02": "- OUT_OF_STOCK"})
	details("product-01", "s4 LOW_STOCK")

	// An unknown store is suggested ahead of a sold-out one, even for a key
	// Catalog has never projected.
	publishStock(t, s, heartbeatPayload(t, 2, time.Now(), false, near,
		blockedKey{StoreID: "s4", ProductID: "product-01", RequiredVersion: 2},
		blockedKey{StoreID: "s1", ProductID: "product-02", RequiredVersion: 1}))
	want("", map[string]string{"product-01": "s1 UNKNOWN", "product-02": "s1 UNKNOWN"})
	details("product-01", "s1 UNKNOWN")
	details("product-02", "s1 UNKNOWN")
	// in_stock=true keeps only verified stock; false is everything else.
	want("&in_stock=true", map[string]string{})
	want("&in_stock=false", map[string]string{"product-01": "s1 UNKNOWN", "product-02": "s1 UNKNOWN"})

	// A projection that awaits a rebuild cannot even tell what is not sold.
	details("product-03", "- OUT_OF_STOCK")
	pgExec(t, testPool(t, s), `INSERT INTO catalog.projection_states (consumer_name, stream_name, status)
		VALUES ('catalog-stock', 'inventory.stream', 'HISTORY_LOST')`)
	details("product-03", "s1 UNKNOWN")
}
