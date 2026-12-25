package events_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

func TestStockInitializedEnvelope(t *testing.T) {
	now := time.Date(2026, 12, 25, 20, 0, 0, 0, time.FixedZone("IST", 5*3600+30*60))
	env, err := events.NewStockInitialized("store_1", "product_1", 1, 100, "corr-1", now)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if m["event_type"] != "StockInitialized" || m["schema_version"].(float64) != 1 ||
		m["producer"] != "inventory" || m["aggregate_type"] != "stock" ||
		m["aggregate_version"].(float64) != 1 || m["correlation_id"] != "corr-1" {
		t.Fatalf("unexpected envelope: %s", raw)
	}
	if v, ok := m["causation_id"]; !ok || v != nil {
		t.Fatalf("causation_id must be present and null, got %s", raw)
	}
	if occ, _ := m["occurred_at"].(string); !strings.HasSuffix(occ, "Z") {
		t.Fatalf("occurred_at must be UTC ending in Z, got %q", occ)
	}
	agg := m["aggregate_id"].(map[string]any)
	if agg["store_id"] != "store_1" || agg["product_id"] != "product_1" || len(agg) != 2 {
		t.Fatalf("unexpected aggregate_id: %#v", agg)
	}
	data := m["data"].(map[string]any)
	if data["available_qty"].(float64) != 100 || len(data) != 1 {
		t.Fatalf("unexpected data: %#v", data)
	}
}

func TestReservationExpiredEnvelope(t *testing.T) {
	resID := uuid.New()
	env, err := events.NewReservationExpired("store_1", "product_1", 2, resID, 5, 100, "corr-2", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	data := m["data"].(map[string]any)
	if m["event_type"] != "ReservationExpired" || data["reservation_id"] != resID.String() ||
		data["qty"].(float64) != 5 || data["available_qty"].(float64) != 100 || len(data) != 3 {
		t.Fatalf("unexpected envelope: %s", raw)
	}
}

func TestProductUpdatedEnvelope(t *testing.T) {
	env, err := events.NewProductUpdated("product_1", 1, events.ProductUpdatedData{
		Name:         "Evaluation Product",
		Quantity:     1,
		Unit:         "unit",
		SellingPrice: 10000,
		IsActive:     true,
		IsFlashSale:  false,
	}, "corr-3", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if m["producer"] != "catalog" || m["aggregate_type"] != "product" || m["aggregate_id"] != "product_1" {
		t.Fatalf("unexpected envelope: %s", raw)
	}
	data := m["data"].(map[string]any)
	if _, ok := data["brand"]; !ok || data["brand"] != nil {
		t.Fatalf("brand must be present as null: %s", raw)
	}
	if _, ok := data["image_url"]; !ok || data["image_url"] != nil {
		t.Fatalf("image_url must be present as null: %s", raw)
	}
	if len(data) != 8 {
		t.Fatalf("expected 8 fields in product data, got %d: %s", len(data), raw)
	}
}

func TestOrderCreatedEnvelope(t *testing.T) {
	orderID := uuid.New()
	userID := uuid.New()
	resID := uuid.New()
	now := time.Date(2026, 12, 25, 20, 1, 0, 0, time.FixedZone("IST", 5*3600+30*60))
	env, err := events.NewOrderCreated(1, events.OrderEventData{
		OrderID:       orderID,
		UserID:        userID,
		ReservationID: resID,
		StoreID:       "s1",
		ProductID:     "milk",
		ProductName:   "Amul Taaza Milk",
		Qty:           3,
		UnitPrice:     3000,
		Amount:        9000,
		Currency:      "INR",
	}, "corr-order-1", now)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if m["event_type"] != "OrderCreated" || m["producer"] != "checkout" ||
		m["aggregate_type"] != "order" || m["aggregate_id"] != orderID.String() ||
		m["aggregate_version"].(float64) != 1 || m["correlation_id"] != "corr-order-1" {
		t.Fatalf("unexpected envelope: %s", raw)
	}
	if occ, _ := m["occurred_at"].(string); !strings.HasSuffix(occ, "Z") {
		t.Fatalf("occurred_at must be UTC ending in Z, got %q", occ)
	}
	data := m["data"].(map[string]any)
	if data["order_id"] != orderID.String() || data["user_id"] != userID.String() ||
		data["reservation_id"] != resID.String() || data["store_id"] != "s1" ||
		data["product_id"] != "milk" || data["product_name"] != "Amul Taaza Milk" ||
		data["qty"].(float64) != 3 || data["unit_price"].(float64) != 3000 ||
		data["amount"].(float64) != 9000 || data["currency"] != "INR" || len(data) != 10 {
		t.Fatalf("unexpected order data: %s", raw)
	}
}
