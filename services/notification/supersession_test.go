package main

import (
	"testing"

	"github.com/google/uuid"
)

func TestSupersedes(t *testing.T) {
	first, retry := uuid.New(), uuid.New()
	fact := func(kind string, version int64, attempt uuid.UUID, refund string) orderFact {
		return orderFact{Type: kind, Version: version, AttemptID: attempt, RefundID: refund}
	}
	failed := fact("PaymentFailed", 3, first, "")
	for _, tc := range []struct {
		name         string
		newer, older orderFact
		want         bool
	}{
		{"confirmation over failure", fact("OrderConfirmed", 5, retry, ""), failed, true},
		{"expiry over failure", fact("OrderExpired", 4, uuid.Nil, ""), failed, true},
		{"cancellation over failure", fact("OrderCancelled", 4, uuid.Nil, ""), failed, true},
		{"older confirmation keeps a failure", fact("OrderConfirmed", 2, first, ""), failed, false},
		{"equal version keeps a failure", fact("OrderExpired", 3, uuid.Nil, ""), failed, false},
		{"refund keeps a failure", fact("RefundCompleted", 5, first, "ref_1"), failed, false},
		{"later failure keeps a failure", fact("PaymentFailed", 5, retry, ""), failed, false},

		{"completion over started refund without ID", fact("RefundCompleted", 6, first, "ref_1"), fact("RefundInitiated", 4, first, ""), true},
		{"completion over started refund with ID", fact("RefundCompleted", 6, first, "ref_1"), fact("RefundInitiated", 4, first, "ref_1"), true},
		{"another attempt's completion", fact("RefundCompleted", 6, retry, "ref_2"), fact("RefundInitiated", 4, first, ""), false},
		{"another refund of the attempt", fact("RefundCompleted", 6, first, "ref_2"), fact("RefundInitiated", 4, first, "ref_1"), false},
		{"older completion", fact("RefundCompleted", 3, first, "ref_1"), fact("RefundInitiated", 4, first, ""), false},
		{"neither names an attempt or refund", fact("RefundCompleted", 6, uuid.Nil, ""), fact("RefundInitiated", 4, uuid.Nil, ""), false},

		{"refund of an older attempt keeps a confirmation", fact("RefundInitiated", 7, first, ""), fact("OrderConfirmed", 5, retry, ""), false},
		{"confirmation keeps a refund of an older attempt", fact("OrderConfirmed", 8, retry, ""), fact("RefundInitiated", 7, first, ""), false},
		{"expiry keeps a started refund", fact("OrderExpired", 8, uuid.Nil, ""), fact("RefundInitiated", 7, first, ""), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := supersedes(tc.newer, tc.older); got != tc.want {
				t.Fatalf("supersedes(%+v, %+v) = %v, want %v", tc.newer, tc.older, got, tc.want)
			}
		})
	}
}
