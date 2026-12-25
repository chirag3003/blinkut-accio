package main

import (
	"strings"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
)

func TestRenderNotification(t *testing.T) {
	_, _, data := sampleOrderConfirmed(t)
	attempt := uuid.MustParse("6f9619ff-8b86-4d01-b42d-00cf4fc964ff")
	order := data.OrderID.String()
	now := time.Date(2026, 12, 25, 20, 5, 0, 0, time.UTC)
	open, closed := "2026-12-25T20:10:00Z", "2026-12-25T20:05:00Z"
	yes, no := true, false
	refund := "ref_1"

	for _, tc := range []struct {
		name, kind string
		change     func(*events.OrderEventData)
		want       []string
		never      []string
	}{
		{"confirmation", "OrderConfirmed", nil,
			[]string{order, "3 x Amul Taaza Milk", "INR 90.00", "confirmed"}, nil},
		{"failure that can be retried", "PaymentFailed",
			func(d *events.OrderEventData) { d.RetryEligible, d.ExpiresAt = &yes, &open },
			[]string{order, "3 x Amul Taaza Milk", "INR 90.00", "failed", "retry before 2026-12-25 20:10 UTC"}, nil},
		{"failure past the deadline", "PaymentFailed",
			func(d *events.OrderEventData) { d.RetryEligible, d.ExpiresAt = &yes, &closed },
			[]string{order, "failed"}, []string{"retry"}},
		{"failure that was never eligible", "PaymentFailed",
			func(d *events.OrderEventData) { d.RetryEligible, d.ExpiresAt = &no, &open },
			[]string{order, "failed"}, []string{"retry"}},
		{"expiry", "OrderExpired", nil,
			[]string{order, "3 x Amul Taaza Milk", "expired"}, nil},
		{"cancellation", "OrderCancelled", nil,
			[]string{order, "3 x Amul Taaza Milk", "cancelled"}, nil},
		{"refund started", "RefundInitiated", nil,
			[]string{order, attempt.String(), "3 x Amul Taaza Milk", "INR 90.00", "started"}, []string{"cancel"}},
		{"refund completed", "RefundCompleted",
			func(d *events.OrderEventData) { d.RefundID = &refund },
			[]string{order, attempt.String(), "INR 90.00", "ref_1", "complete"}, []string{"cancel"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			facts := data
			facts.PaymentAttemptID = &attempt
			if tc.change != nil {
				tc.change(&facts)
			}
			msg, err := renderNotification(tc.kind, facts, now)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range tc.want {
				if !strings.Contains(msg, want) {
					t.Errorf("message %q is missing %q", msg, want)
				}
			}
			for _, never := range tc.never {
				if strings.Contains(strings.ToLower(msg), never) {
					t.Errorf("message %q must not say %q", msg, never)
				}
			}
		})
	}
}
