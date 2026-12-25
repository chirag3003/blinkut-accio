package main

import (
	"fmt"
	"time"

	"blinkut/internal/events"
)

func formatAmount(amount int64, currency string) string {
	return fmt.Sprintf("%s %d.%02d", currency, amount/100, amount%100)
}

// renderNotification renders a self-contained customer message from the
// immutable order event facts without calling any other service.
func renderNotification(notificationType string, data events.OrderEventData, _ time.Time) (string, error) {
	total := formatAmount(data.Amount, data.Currency)
	switch notificationType {
	case "OrderConfirmed":
		return fmt.Sprintf("Order %s confirmed: %d x %s, total %s",
			data.OrderID, data.Qty, data.ProductName, total), nil
	case "PaymentFailed":
		return fmt.Sprintf("Payment failed for order %s: %d x %s, total %s",
			data.OrderID, data.Qty, data.ProductName, total), nil
	case "OrderExpired":
		return fmt.Sprintf("Order %s expired: reservation for %d x %s expired",
			data.OrderID, data.Qty, data.ProductName), nil
	case "OrderCancelled":
		return fmt.Sprintf("Order %s cancelled: %d x %s",
			data.OrderID, data.Qty, data.ProductName), nil
	case "RefundInitiated":
		return fmt.Sprintf("Refund initiated for order %s: %s",
			data.OrderID, total), nil
	case "RefundCompleted":
		return fmt.Sprintf("Refund completed for order %s: %s",
			data.OrderID, total), nil
	default:
		return "", fmt.Errorf("unsupported notification type %q", notificationType)
	}
}
