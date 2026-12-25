package integration

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

func TestReplayNotificationDeliveryRechecksEligibility(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool := openPool(t, s.DatabaseURL)
	worker := startNotification(t, s, "MOCK_NOTIFICATION_MODE=permanent_failure")
	order := newSaleOrder()
	order.publish(t, s, "PaymentFailed", 2, order.first)
	failed := jobState{Status: "DEAD_LETTER", Attempts: 1}
	waitForJobs(t, pool, order.id, map[string]jobState{"PaymentFailed": failed})
	staleID := onlyDeadLetterID(t, s, "notification", "delivery")
	order.publish(t, s, "OrderExpired", 3, uuid.Nil)
	stale := failed
	stale.Superseded = true
	waitForJobs(t, pool, order.id, map[string]jobState{"PaymentFailed": stale, "OrderExpired": failed})
	worker.Stop(t)

	list := mustRunCommand(t, s, "notification", "dlq", "list", "-source", "delivery")
	var currentID string
	for line := range strings.SplitSeq(strings.TrimSpace(list), "\n") {
		var row struct {
			ID   string `json:"id"`
			Kind string `json:"event_type"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if row.Kind == "OrderExpired" {
			currentID = row.ID
		}
	}
	if currentID == "" {
		t.Fatalf("current job missing: %s", list)
	}
	out := mustRunCommand(t, s, "notification", "dlq", "replay-all", "-source", "delivery")
	if !strings.Contains(out, `"outcome":"rescheduled"`) || !strings.Contains(out, `"outcome":"ineligible"`) {
		t.Fatalf("want one rescheduled and one ineligible job: %s", out)
	}
	waitForJobs(t, pool, order.id, map[string]jobState{"PaymentFailed": stale, "OrderExpired": pendingJob})
	for _, id := range []string{staleID, currentID} {
		out := mustRunCommand(t, s, "notification", "dlq", "inspect", "-source", "delivery", "-id", id)
		if !strings.Contains(out, `"delivered_at": null`) {
			t.Fatalf("reported delivery before the worker ran: %s", out)
		}
	}

	worker.Restart(t, "MOCK_NOTIFICATION_MODE=normal")
	waitForJobs(t, pool, order.id, map[string]jobState{"PaymentFailed": stale, "OrderExpired": deliveredJob})
	mustRunCommand(t, s, "notification", "dlq", "replay", "-source", "delivery", "-id", currentID)
	if got := mockDeliveriesForOrder(t, pool, order.id.String()); len(got) != 1 || got[0].NotificationID != currentID {
		t.Fatalf("want exactly the current job sent: %+v", got)
	}
}

func TestReplayNotificationInputDeduplicatesJobs(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool := openPool(t, s.DatabaseURL)
	order := newSaleOrder()
	env, err := events.NewOrderExpired(2, events.OrderEventData{
		OrderID: order.id, UserID: order.user, ReservationID: uuid.New(), StoreID: "s1", ProductID: "milk",
		ProductName: "Milk", Qty: 2, UnitPrice: 3000, Amount: 6000, Currency: "INR",
	}, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	raw := encodeStockEvent(t, env)
	ids := []string{uuid.NewString(), uuid.NewString()}
	for _, id := range ids {
		if _, err := pool.Exec(t.Context(), `INSERT INTO notification.dead_letter_events (
			id, event_id, event_type, consumer_name, raw_payload, error_reason
		) VALUES ($1, $2, 'OrderExpired', 'notification', $3, 'old handler rejected the payload')`,
			id, env.EventID, raw); err != nil {
			t.Fatal(err)
		}
	}
	mustRunCommand(t, s, "notification", "dlq", "replay-all", "-source", "consumer")
	for _, id := range ids {
		wantLetter(t, s, "notification", "consumer", id, "REPLAYED", raw, 1)
	}
	startNotification(t, s)
	waitForJobs(t, pool, order.id, map[string]jobState{"OrderExpired": deliveredJob})
	if got := mockDeliveriesForOrder(t, pool, order.id.String()); len(got) != 1 {
		t.Fatalf("want one mock delivery: %+v", got)
	}
}
