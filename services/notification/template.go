package main

import (
	"errors"
	"fmt"
	"time"

	"blinkut/internal/events"
)

func formatAmount(amount int64, currency string) string {
	return fmt.Sprintf("%s %d.%02d", currency, amount/100, amount%100)
}

// renderNotification renders a self-contained customer message from the
// immutable order event facts without calling any other service. now is the
// time of delivery, which decides whether a retry can still be offered.
func renderNotification(notificationType string, data events.OrderEventData, now time.Time) (string, error) {
	total := formatAmount(data.Amount, data.Currency)
	items := fmt.Sprintf("%d x %s", data.Qty, data.ProductName)
	switch notificationType {
	case "OrderConfirmed":
		return fmt.Sprintf("Order %s confirmed: %s, total %s", data.OrderID, items, total), nil
	case "PaymentFailed":
		msg := fmt.Sprintf("Payment failed for order %s: %s, total %s", data.OrderID, items, total)
		if data.RetryEligible != nil && *data.RetryEligible && data.ExpiresAt != nil {
			deadline, err := time.Parse(time.RFC3339Nano, *data.ExpiresAt)
			if err != nil {
				return "", fmt.Errorf("parse expires_at: %w", err)
			}
			if now.Before(deadline) {
				msg += ". You can retry before " + deadline.UTC().Format("2006-01-02 15:04 MST")
			}
		}
		return msg, nil
	case "OrderExpired":
		return fmt.Sprintf("Order %s expired: the reservation for %s expired", data.OrderID, items), nil
	case "OrderCancelled":
		return fmt.Sprintf("Order %s cancelled: %s", data.OrderID, items), nil
	case "RefundInitiated", "RefundCompleted":
		// A refund concerns one payment. Another payment of the order may have
		// succeeded, so say nothing about the order itself.
		if data.PaymentAttemptID == nil {
			return "", errors.New("refund event names no payment attempt")
		}
		state := "started"
		if notificationType == "RefundCompleted" {
			state = "complete"
		}
		msg := fmt.Sprintf("Refund of %s %s for payment %s on order %s (%s)",
			total, state, *data.PaymentAttemptID, data.OrderID, items)
		if data.RefundID != nil {
			msg += ", reference " + *data.RefundID
		}
		return msg, nil
	default:
		return "", fmt.Errorf("unsupported notification type %q", notificationType)
	}
}
