package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

func sampleOrderConfirmed(t *testing.T) ([]byte, events.Envelope, events.OrderEventData) {
	t.Helper()
	attemptID := uuid.New()
	data := events.OrderEventData{
		OrderID:          uuid.New(),
		UserID:           uuid.New(),
		ReservationID:    uuid.New(),
		StoreID:          "s1",
		ProductID:        "milk",
		ProductName:      "Amul Taaza Milk",
		Qty:              3,
		UnitPrice:        3000,
		Amount:           9000,
		Currency:         "INR",
		PaymentAttemptID: &attemptID,
	}
	env, err := events.NewOrderConfirmed(2, data, "corr-test-1", time.Date(2026, 12, 25, 20, 1, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return raw, env, data
}

func TestParseOrderEvent(t *testing.T) {
	raw, env, data := sampleOrderConfirmed(t)

	t.Run("accepts valid OrderConfirmed", func(t *testing.T) {
		parsed, err := parseOrderEvent(raw)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if parsed.Envelope.EventID != env.EventID || parsed.Data.OrderID != data.OrderID ||
			parsed.Data.UserID != data.UserID || parsed.Data.ProductName != "Amul Taaza Milk" ||
			parsed.Data.Qty != 3 || parsed.Data.Amount != 9000 {
			t.Fatalf("unexpected parsed event: %+v", parsed)
		}
	})

	t.Run("rejects malformed JSON", func(t *testing.T) {
		if _, err := parseOrderEvent([]byte(`{not-json`)); err == nil {
			t.Fatal("expected error for malformed JSON")
		}
	})

	t.Run("rejects OrderCreated as non-notifiable", func(t *testing.T) {
		createdEnv, err := events.NewOrderCreated(1, events.OrderEventData{
			OrderID: data.OrderID, UserID: data.UserID, ReservationID: data.ReservationID,
			StoreID: data.StoreID, ProductID: data.ProductID, ProductName: data.ProductName,
			Qty: data.Qty, UnitPrice: data.UnitPrice, Amount: data.Amount, Currency: data.Currency,
		}, "corr-created", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(createdEnv)
		if _, err := parseOrderEvent(b); err == nil {
			t.Fatal("expected error for OrderCreated")
		}
	})

	t.Run("rejects aggregate_id mismatch", func(t *testing.T) {
		bad := env
		bad.AggregateID, _ = json.Marshal(uuid.NewString())
		b, _ := json.Marshal(bad)
		if _, err := parseOrderEvent(b); err == nil {
			t.Fatal("expected error when aggregate_id != data.order_id")
		}
	})

	t.Run("rejects amount mismatch", func(t *testing.T) {
		badData := data
		badData.Amount = 9999
		badEnv, err := events.NewOrderConfirmed(2, badData, "corr-bad-amt", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(badEnv)
		if _, err := parseOrderEvent(b); err == nil {
			t.Fatal("expected error when amount != qty * unit_price")
		}
	})

	t.Run("rejects unknown schema version", func(t *testing.T) {
		bad := env
		bad.SchemaVersion = 99
		b, _ := json.Marshal(bad)
		if _, err := parseOrderEvent(b); err == nil {
			t.Fatal("expected error for unknown schema version")
		}
	})
}

func TestRenderOrderConfirmed(t *testing.T) {
	_, _, data := sampleOrderConfirmed(t)
	msg, err := renderNotification("OrderConfirmed", data, time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, want := range []string{"Amul Taaza Milk", "3", "INR 90.00", data.OrderID.String()} {
		if !strings.Contains(msg, want) {
			t.Fatalf("rendered message %q missing %q", msg, want)
		}
	}
}

func TestBackoffBounds(t *testing.T) {
	base, capDur := time.Second, time.Minute
	for retry := int32(0); retry < 10; retry++ {
		for range 50 {
			d := backoff(base, capDur, retry)
			if d < base {
				t.Fatalf("retry %d: delay %s below base %s", retry, d, base)
			}
			if d > capDur {
				t.Fatalf("retry %d: delay %s above cap %s", retry, d, capDur)
			}
		}
	}
	if d := backoff(base, capDur, 6); d != capDur {
		t.Fatalf("retry 6: expected capped delay %s, got %s", capDur, d)
	}
}

func TestSettingsDefaults(t *testing.T) {
	cfg, err := loadSettings()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.MaxAttempts != 8 || cfg.DeliveryTimeout != 5*time.Second ||
		cfg.Lease != 30*time.Second || cfg.RetryBase != time.Second || cfg.RetryCap != time.Minute {
		t.Fatalf("defaults do not match Flow 06: %+v", cfg)
	}
}
