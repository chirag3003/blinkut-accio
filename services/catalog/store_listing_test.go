package main

import "testing"

func TestStockAvailabilityThresholds(t *testing.T) {
	for qty, want := range map[int64]string{
		0: "OUT_OF_STOCK", 1: "LOW_STOCK", 5: "LOW_STOCK", 6: "IN_STOCK",
	} {
		state, remaining := stockAvailability(qty, 5)
		if state != want {
			t.Errorf("%d units: %s, want %s", qty, state, want)
		}
		if exact := want == "LOW_STOCK"; (remaining != nil) != exact || (exact && *remaining != qty) {
			t.Errorf("%d units: remaining_qty %v", qty, remaining)
		}
	}
}
