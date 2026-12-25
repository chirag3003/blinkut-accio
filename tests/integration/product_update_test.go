package integration

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"
)

// TestProductUpdateCommand follows one product revision from the operator's
// command through Catalog's relay and Inventory's product projector to the
// prices customers reserve at.
func TestProductUpdateCommand(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 5, 3)
	locked := Reserve(t, gw, users[0].Token, "product-update-1", reserveAtBody("s1", "milk", 1, 1), http.StatusOK, "")

	out := mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2500")
	if want := "update-product: product milk revised to price_version 2"; !strings.Contains(out, want) {
		t.Fatalf("update summary misses %q: %s", want, out)
	}

	all := ReadStream(t, s, "catalog.stream", 15*time.Second, ProductVersion("milk", 2))
	revised := OfProduct(all, "milk")
	var data events.ProductUpdatedData
	if err := json.Unmarshal(revised[len(revised)-1].Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.SellingPrice != 2500 || data.Name != "Evaluation Product" || !data.IsActive {
		t.Fatalf("published product: %+v", data)
	}

	// Inventory applies the revision: new reservations price at it, and a
	// reserve with the older version is refused.
	Eventually(t, 15*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, users[1].Token, "", reserveAtBody("s1", "milk", 1, 2))
		return err == nil && res.Status == http.StatusOK
	})
	Reserve(t, gw, users[2].Token, "product-update-3", reserveAtBody("s1", "milk", 1, 1), http.StatusConflict, "PRICE_CHANGED")

	if item := cartItem(t, gw, users[0].Token, locked.ReservationID); item.UnitPrice != 10000 {
		t.Fatalf("the existing Reservation must keep its price 10000, got %d", item.UnitPrice)
	}
	if item := cartItem(t, gw, users[1].Token, ""); item.UnitPrice != 2500 {
		t.Fatalf("the new Reservation must lock the new price 2500, got %d", item.UnitPrice)
	}

	t.Run("the revision rises only when a replicated field changes", func(t *testing.T) {
		if out := mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2500"); !strings.Contains(out, "price_version 2 unchanged") {
			t.Fatalf("repeating the update must keep the revision: %s", out)
		}
		if out := mustRunCommand(t, s, "update-product", "-product", "milk", "-description", "Festival pack"); !strings.Contains(out, "price_version 2 unchanged") {
			t.Fatalf("a description change must keep the revision: %s", out)
		}
		if out := mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2800"); !strings.Contains(out, "revised to price_version 3") {
			t.Fatalf("a price change must raise the revision: %s", out)
		}
		all = ReadStream(t, s, "catalog.stream", 15*time.Second, ProductVersion("milk", 3))
		var versions []int64
		for _, env := range OfProduct(all, "milk") {
			versions = append(versions, env.AggregateVersion)
		}
		want := []int64{1, 2, 3}
		if len(versions) != len(want) {
			t.Fatalf("published revisions %v, want %v", versions, want)
		}
		for i := range want {
			if versions[i] != want[i] {
				t.Fatalf("published revisions %v, want %v", versions, want)
			}
		}
	})

	t.Run("invalid prices and pack sizes are rejected", func(t *testing.T) {
		if out, err := runCommand(t, s, "update-product", "-product", "milk", "-price", "20000"); err == nil ||
			!strings.Contains(out, "invalid selling price 20000") {
			t.Fatalf("a price above MRP must fail: %v: %s", err, out)
		}
		if out, err := runCommand(t, s, "update-product", "-product", "milk", "-pack-size", "0"); err == nil ||
			!strings.Contains(out, "invalid pack size") {
			t.Fatalf("a zero pack size must fail: %v: %s", err, out)
		}
	})
}

// cartItem returns one live line of the customer's cart; with an empty ID,
// the only one.
func cartItem(t *testing.T, gw, token, reservationID string) cartTestItem {
	t.Helper()
	cart := getCart(t, gw, token)
	if reservationID == "" {
		if len(cart.Items) != 1 {
			t.Fatalf("want one cart line, got %+v", cart.Items)
		}
		return cart.Items[0]
	}
	for _, item := range cart.Items {
		if item.ReservationID == reservationID {
			return item
		}
	}
	t.Fatalf("no cart line %s in %+v", reservationID, cart.Items)
	return cartTestItem{}
}
