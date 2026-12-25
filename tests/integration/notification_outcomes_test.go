package integration

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// deliveredMessage waits for the order's one message of a type.
func deliveredMessage(t *testing.T, pool *pgxpool.Pool, order, kind string) (message string) {
	t.Helper()
	Eventually(t, 10*time.Second, func() bool {
		sent := mockDeliveriesForOrder(t, pool, order)
		i := slices.IndexFunc(sent, func(d mockDeliveryRow) bool { return d.NotificationType == kind })
		if i >= 0 {
			message = sent[i].Message
		}
		return i >= 0
	})
	return message
}

func expectText(t *testing.T, message string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(message, w) {
			t.Fatalf("message %q is missing %q", message, w)
		}
	}
}

// Every message comes from an event Checkout published itself.
func TestNotificationOutcomes(t *testing.T) {
	t.Parallel()
	s, rs := startReservationStack(t)
	s.Start(t, "notification", "NOTIFICATION_WORKER_INTERVAL=25ms",
		"MOCK_NOTIFICATION_MIN_DELAY=1ms", "MOCK_NOTIFICATION_MAX_DELAY=1ms")

	t.Run("a failed payment and then a cancelled order", func(t *testing.T) {
		u, reservation, order := rs.failed(t, "nf-cancel")
		expectText(t, deliveredMessage(t, rs.Pool, order, "PaymentFailed"),
			order, "2 x Evaluation Product", "INR 200.00", "retry")
		rs.cancel(t, u, reservation)
		expectText(t, deliveredMessage(t, rs.Pool, order, "OrderCancelled"),
			order, "2 x Evaluation Product", "cancelled")
	})

	t.Run("an expired order and the refund of its late capture", func(t *testing.T) {
		u, reservation, order := rs.buy(t, "nf-refund")
		attempt, _, _ := attemptOf(t, rs.CheckoutStack, order, 1)
		endHold(t, rs.CheckoutStack, reservation, order)
		waitForOrder(t, rs.GW, u, order, "EXPIRED", "TIMED_OUT", "NONE")
		expectText(t, deliveredMessage(t, rs.Pool, order, "OrderExpired"),
			order, "2 x Evaluation Product", "expired")

		sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "payment.succeeded"))
		expectText(t, deliveredMessage(t, rs.Pool, order, "RefundInitiated"),
			order, attempt, "INR 200.00")

		sendEvent(t, rs.GW, attemptEvent(t, rs.CheckoutStack, order, 1, "refund.succeeded"))
		completed := deliveredMessage(t, rs.Pool, order, "RefundCompleted")
		expectText(t, completed, order, attempt, "INR 200.00", "complete")
		if strings.Contains(strings.ToLower(completed), "cancel") {
			t.Fatalf("a refund message must not speak of cancelling: %q", completed)
		}
	})
}
