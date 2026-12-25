package integration

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"
)

// TestRestockCommand checks what an operator sees when restocking a product
// during the sale: more units, a raised total and a StockReplenished record.
func TestRestockCommand(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	EvalSetup(t, gw, "s1", "milk", 5, 1)

	out := mustRunCommand(t, s, "restock", "-store", "s1", "-product", "milk", "-qty", "50")
	if want := "restock: store s1 product milk +50 units: available 55 version 2"; !strings.Contains(out, want) {
		t.Fatalf("restock summary misses %q: %s", want, out)
	}

	stock := OfStock(ReadStream(t, s, "inventory.stream", 15*time.Second, StockVersion("s1", "milk", 2)), "s1", "milk")
	last := stock[len(stock)-1]
	if last.EventType != "StockReplenished" {
		t.Fatalf("restock event: %s", last.EventType)
	}
	var data events.StockInitializedData
	if err := json.Unmarshal(last.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.AvailableQty != 55 {
		t.Fatalf("restocked availability: %d", data.AvailableQty)
	}
	if state := CheckStock(t, sale.Pool, "s1", "milk", 55); state.Total != 55 || state.Available != 55 {
		t.Fatalf("restocked stock: %+v", state)
	}
	WaitForAvailability(t, gw, "s1", "milk", "IN_STOCK", 0)

	t.Run("an empty or unknown stock row is rejected", func(t *testing.T) {
		if out, err := runCommand(t, s, "restock", "-store", "s1", "-product", "milk", "-qty", "0"); err == nil {
			t.Fatalf("zero restock must fail: %s", out)
		}
		if out, err := runCommand(t, s, "restock", "-store", "s1", "-product", "ghost", "-qty", "5"); err == nil ||
			!strings.Contains(out, "no stock row") {
			t.Fatalf("restock without a stock row must fail: %v: %s", err, out)
		}
	})
}
