package main

import (
	"slices"
	"strings"
	"testing"
)

func TestStockAvailabilityThresholds(t *testing.T) {
	for qty, want := range map[int64]string{
		0: "OUT_OF_STOCK", 1: "LOW_STOCK", 5: "LOW_STOCK", 6: "IN_STOCK",
	} {
		state, remaining := stockAvailability(stockLevel{Available: qty}, 5)
		if state != want {
			t.Errorf("%d units: %s, want %s", qty, state, want)
		}
		if exact := want == "LOW_STOCK"; (remaining != nil) != exact || (exact && *remaining != qty) {
			t.Errorf("%d units: remaining_qty %v", qty, remaining)
		}
	}
}

// The Gateway tests cannot hold a product at UNKNOWN next to verified stock.
func TestInStockKeepsOnlyVerifiedStock(t *testing.T) {
	var products []catalogProduct
	for _, state := range []string{"IN_STOCK", "LOW_STOCK", "OUT_OF_STOCK", "UNKNOWN"} {
		products = append(products, catalogProduct{productMetadata: productMetadata{ID: state}, Availability: state})
	}
	for inStock, want := range map[bool]string{true: "IN_STOCK LOW_STOCK", false: "OUT_OF_STOCK UNKNOWN"} {
		got, _ := listingOptions{sort: "name_asc", inStock: &inStock}.apply(slices.Clone(products))
		var ids []string
		for _, product := range got {
			ids = append(ids, product.ID)
		}
		if strings.Join(ids, " ") != want {
			t.Errorf("in_stock=%t: %v, want %s", inStock, ids, want)
		}
	}
}
