package main

import (
	"testing"
	"time"
)

func TestDeliveryBackoff(t *testing.T) {
	// Retry-After is a separate lower bound applied by the dispatcher.
	for retries, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		base := time.Duration(seconds) * time.Second
		delay := backoff(time.Second, time.Minute, int32(retries))
		if delay < base || delay > min(time.Minute, base+base/4) {
			t.Fatalf("retry %d: %s outside jitter window starting at %s", retries+1, delay, base)
		}
	}
}
