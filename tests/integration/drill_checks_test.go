package integration

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// notDone lists the work that must finish by itself once a sale has closed.
var notDone = map[string]string{
	"orders":        `SELECT id::text || ' ' || status FROM checkout.orders WHERE status NOT IN ('CONFIRMED', 'EXPIRED', 'CANCELLED', 'REFUNDED')`,
	"sagas":         `SELECT id::text || ' ' || current_step FROM checkout.sagas WHERE status IN ('IN_PROGRESS', 'COMPENSATING', 'STUCK')`,
	"refunds":       `SELECT id::text FROM checkout.payment_attempts WHERE refund_status IN ('PENDING', 'FAILED')`,
	"holds":         `SELECT id::text || ' ' || status FROM inventory.reservations WHERE status IN ('ACTIVE', 'PAYMENT_PENDING')`,
	"receipts":      `SELECT event_id || ' ' || status FROM checkout.webhook_inbox WHERE status <> 'PROCESSED'`,
	"notifications": `SELECT id::text || ' ' || status FROM notification.deliveries WHERE status NOT IN ('DELIVERED', 'SUPERSEDED')`,
	"stock outbox":  `SELECT event_id::text || ' ' || status FROM inventory.outbox_events WHERE status <> 'PUBLISHED' AND aggregate_type <> 'heartbeat'`,
	"order outbox":  `SELECT event_id::text || ' ' || status FROM checkout.outbox_events WHERE status <> 'PUBLISHED'`,
	"price outbox":  `SELECT event_id::text || ' ' || status FROM catalog.outbox_events WHERE status <> 'PUBLISHED'`,
	"unannounced orders": `SELECT event_id::text || ' ' || event_type FROM checkout.outbox_events e WHERE event_type <> 'OrderCreated'
		AND NOT EXISTS (SELECT 1 FROM notification.deliveries d WHERE d.event_id = e.event_id)`,
}

// violations lists what must never be true of a finished sale.
var violations = map[string]string{
	"confirmed order without its sold units and its one kept payment": `
		SELECT o.id::text FROM checkout.orders o LEFT JOIN inventory.reservations r ON r.id = o.reservation_id
		WHERE o.status = 'CONFIRMED' AND (r.status IS DISTINCT FROM 'CONFIRMED' OR r.order_id <> o.id OR r.user_id <> o.user_id
			OR r.payment_attempt_id IS DISTINCT FROM o.fulfilling_attempt_id
			OR (SELECT count(*) FROM checkout.payment_attempts a WHERE a.order_id = o.id AND a.payment_status = 'SUCCEEDED'
				AND a.refund_status = 'NONE' AND a.id = o.fulfilling_attempt_id AND a.amount = r.qty * r.unit_price) <> 1)`,
	"sold units without a confirmed order": `
		SELECT r.id::text FROM inventory.reservations r LEFT JOIN checkout.orders o ON o.reservation_id = r.id
		WHERE r.status = 'CONFIRMED' AND o.status IS DISTINCT FROM 'CONFIRMED'`,
	"captured payment neither kept for its order nor refunded once in full": `
		SELECT p.payment_id FROM checkout.mock_payments p
		JOIN checkout.payment_attempts a ON a.id = p.payment_attempt_id JOIN checkout.orders o ON o.id = p.order_id
		LEFT JOIN checkout.mock_refunds f ON f.payment_id = p.payment_id
		WHERE p.status = 'SUCCEEDED' AND NOT (
			(o.status = 'CONFIRMED' AND o.fulfilling_attempt_id = a.id AND f.refund_id IS NULL)
			OR (a.refund_status = 'REFUNDED' AND f.status = 'SUCCEEDED' AND f.amount = p.amount))`,
	"refund of a payment that was not captured": `
		SELECT f.refund_id FROM checkout.mock_refunds f JOIN checkout.mock_payments p USING (payment_id) WHERE p.status <> 'SUCCEEDED'`,
	"closed order that hides a refund, or shows one that never was": `
		SELECT o.id::text FROM checkout.orders o WHERE o.status <> 'CONFIRMED' AND (o.status = 'REFUNDED') <>
			EXISTS (SELECT 1 FROM checkout.payment_attempts a WHERE a.order_id = o.id AND a.refund_status = 'REFUNDED')`,
	"event without exactly one notification job for its customer": `
		SELECT e.event_id::text FROM checkout.outbox_events e LEFT JOIN notification.deliveries d ON d.event_id = e.event_id
			AND d.user_id::text = e.payload->'data'->>'user_id' AND d.notification_type = e.event_type
		WHERE e.event_type <> 'OrderCreated' GROUP BY e.event_id HAVING count(d.id) <> 1`,
	"notification job without an event": `
		SELECT d.id::text FROM notification.deliveries d WHERE NOT EXISTS (
			SELECT 1 FROM checkout.outbox_events e WHERE e.event_id = d.event_id AND e.event_type <> 'OrderCreated')`,
	"delivered job that its customer did not get, or the reverse": `
		SELECT d.id::text FROM notification.deliveries d LEFT JOIN notification.mock_deliveries m ON m.notification_id = d.id
		WHERE (d.status = 'DELIVERED') <> (m.notification_id IS NOT NULL) OR m.user_id <> d.user_id`,
	"message suppressed although nothing newer made it stale": `
		SELECT d.id::text FROM notification.deliveries d WHERE d.status = 'SUPERSEDED' AND NOT EXISTS (
			SELECT 1 FROM notification.deliveries n WHERE n.order_id = d.order_id AND n.aggregate_version > d.aggregate_version
			AND CASE d.notification_type
				WHEN 'PaymentFailed' THEN n.notification_type IN ('OrderConfirmed', 'OrderExpired', 'OrderCancelled')
				WHEN 'RefundInitiated' THEN n.notification_type = 'RefundCompleted' AND n.payment_attempt_id = d.payment_attempt_id
				ELSE false END)`,
	"dead letter": `
		SELECT 'catalog ' || error_reason FROM catalog.dead_letter_events UNION ALL
		SELECT 'inventory ' || error_reason FROM inventory.dead_letter_events UNION ALL
		SELECT 'checkout ' || error_reason FROM checkout.dead_letter_events UNION ALL
		SELECT 'notification ' || error_reason FROM notification.dead_letter_events UNION ALL
		SELECT 'provider ' || last_error FROM checkout.mock_webhook_deliveries WHERE status = 'DEAD_LETTER'`,
}

// checkFinalState waits for all work to end, then checks stock, orders,
// payments, notifications and Catalog, against each other and against what the
// Customers were told.
func checkFinalState(t *testing.T, sys *System, pool *pgxpool.Pool, told *ledger, seeded map[listing]int64) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Minute); ; time.Sleep(500 * time.Millisecond) {
		var open []string
		for _, what := range slices.Sorted(maps.Keys(notDone)) {
			if rows := textRows(t, pool, notDone[what]); len(rows) > 0 {
				open = append(open, fmt.Sprintf("%d %s such as %s", len(rows), what, rows[0]))
			}
		}
		if len(open) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not finished: %s", strings.Join(open, "; "))
		}
	}
	for what, query := range violations {
		if rows := textRows(t, pool, query); len(rows) > 0 {
			t.Errorf("%d times: %s, such as %s", len(rows), what, rows[0])
		}
	}

	var units, sold int64
	for at, quantity := range seeded {
		stock := CheckStock(t, pool, at.store, at.product, quantity)
		if stock.Total != quantity || stock.Reserved != 0 {
			t.Errorf("%v: %+v, seeded %d", at, stock, quantity)
		}
		if ordered := textRows(t, pool, fmt.Sprintf(`SELECT COALESCE(sum(qty), 0)::text FROM checkout.orders
			WHERE status = 'CONFIRMED' AND store_id = '%s' AND product_id = '%s'`, at.store, at.product)); ordered[0] != fmt.Sprint(stock.Sold) {
			t.Errorf("%v: %d units sold, %s in confirmed orders", at, stock.Sold, ordered[0])
		}
		units, sold = units+quantity, sold+stock.Sold
	}
	if left := CheckStock(t, pool, hot.store, hot.product, seeded[hot]).Available; left > 0 {
		t.Logf("%d hot units were left", left)
	}

	reservations := textRows(t, pool, `SELECT id::text FROM inventory.reservations ORDER BY 1`)
	if got := slices.Sorted(maps.Keys(told.reservations)); !slices.Equal(got, reservations) {
		t.Errorf("Customers know of %d reservations, Inventory has %d", len(got), len(reservations))
	}
	orders := map[string]string{}
	byStatus := map[string]int{}
	for _, row := range textRows(t, pool, `SELECT id::text || ' ' || status FROM checkout.orders`) {
		id, status, _ := strings.Cut(row, " ")
		orders[id] = status
		byStatus[status]++
		if _, known := told.orders[id]; !known {
			t.Errorf("order %s is %s, but its Customer never learned of it", id, status)
		}
	}
	for id, status := range told.orders {
		if orders[id] == "" || status == "CONFIRMED" && orders[id] != status {
			t.Errorf("order %s was shown as %q and is now %q", id, status, orders[id])
		}
	}
	for _, status := range []string{"CONFIRMED", "EXPIRED", "REFUNDED"} {
		if byStatus[status] == 0 {
			t.Errorf("the sale had no %s order: %v", status, byStatus)
		}
	}

	waitForStockMatch(t, pool)
	for _, catalog := range sys.Catalogs {
		for at, quantity := range seeded {
			state, qty := wantAvailability(CheckStock(t, pool, at.store, at.product, quantity).Available)
			WaitForAvailability(t, catalog.URL, at.store, at.product, state, qty)
		}
	}
	t.Logf("%d orders %v from %d reservations; %d of %d units sold, 0 oversold; %s messages delivered, %s suppressed",
		len(orders), byStatus, len(reservations), sold, units,
		textRows(t, pool, `SELECT count(*)::text FROM notification.mock_deliveries`)[0],
		textRows(t, pool, `SELECT count(*)::text FROM notification.deliveries WHERE status = 'SUPERSEDED'`)[0])
}

func wantAvailability(available int64) (state string, qty int64) {
	switch {
	case available == 0:
		return "OUT_OF_STOCK", 0
	case available <= 5:
		return "LOW_STOCK", available
	}
	return "IN_STOCK", 0
}
