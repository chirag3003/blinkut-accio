package main

import (
	"slices"

	"github.com/google/uuid"
)

// orderFact is what supersession compares between two events of one order.
type orderFact struct {
	Type      string
	Version   int64
	AttemptID uuid.UUID // Nil when the event names no attempt
	RefundID  string    // empty until the provider assigns one
}

// supersessionRules are Flow 06 §6.18: a message of type stale is out of date
// once the order has a newer event of one of the types in by.
var supersessionRules = []struct {
	stale string
	by    []string
	// matches narrows the rule within the order; nil means any event of it.
	matches func(stale, newer orderFact) bool
}{
	{stale: "PaymentFailed", by: []string{"OrderConfirmed", "OrderExpired", "OrderCancelled"}},
	{stale: "RefundInitiated", by: []string{"RefundCompleted"}, matches: sameRefund},
}

// supersedes reports whether newer makes older's message obsolete. Both belong
// to the same order. Aggregate versions decide, never arrival times.
func supersedes(newer, older orderFact) bool {
	if newer.Version <= older.Version {
		return false
	}
	for _, rule := range supersessionRules {
		if rule.stale == older.Type && slices.Contains(rule.by, newer.Type) {
			return rule.matches == nil || rule.matches(older, newer)
		}
	}
	return false
}

// sameRefund matches by refund ID, or by attempt while one side has no ID: a
// full refund belongs to exactly one attempt.
func sameRefund(a, b orderFact) bool {
	if a.RefundID != "" && b.RefundID != "" {
		return a.RefundID == b.RefundID
	}
	return a.AttemptID != uuid.Nil && a.AttemptID == b.AttemptID
}
