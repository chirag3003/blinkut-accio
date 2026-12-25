package integration

import (
	"bytes"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// saleOrder writes the events of one order as Checkout would publish them.
type saleOrder struct {
	id, user     uuid.UUID
	first, retry uuid.UUID // payment attempts
}

func newSaleOrder() saleOrder {
	return saleOrder{id: uuid.New(), user: uuid.New(), first: uuid.New(), retry: uuid.New()}
}

func (o saleOrder) publish(t *testing.T, s *Stack, kind string, version int64, attempt uuid.UUID) {
	t.Helper()
	data := events.OrderEventData{
		OrderID: o.id, UserID: o.user, ReservationID: uuid.New(), StoreID: "s1", ProductID: "milk",
		ProductName: "Milk", Qty: 2, UnitPrice: 3000, Amount: 6000, Currency: "INR",
	}
	if attempt != uuid.Nil {
		data.PaymentAttemptID = &attempt
	}
	build, key := events.NewOrderExpired, events.RoutingOrderExpired
	switch kind {
	case "OrderConfirmed":
		build, key = events.NewOrderConfirmed, events.RoutingOrderConfirmed
	case "OrderCancelled":
		build, key = events.NewOrderCancelled, events.RoutingOrderCancelled
	case "PaymentFailed":
		build, key = events.NewPaymentFailed, events.RoutingPaymentFailed
		eligible, expires := true, time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)
		data.RetryEligible, data.ExpiresAt = &eligible, &expires
	case "RefundInitiated":
		build, key = events.NewRefundInitiated, events.RoutingRefundInitiated
	case "RefundCompleted":
		build, key = events.NewRefundCompleted, events.RoutingRefundCompleted
		refund := "ref_" + attempt.String()
		data.RefundID = &refund
	}
	env, err := build(version, data, "corr-supersession", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	publishNotificationEvent(t, s, key, raw)
}

type jobState struct {
	Status     string
	Attempts   int
	Superseded bool
}

func jobStates(t *testing.T, pool *pgxpool.Pool, order uuid.UUID) map[string]jobState {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT notification_type, status, attempt_count, superseded_at IS NOT NULL
		FROM notification.deliveries WHERE order_id = $1`, order)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	states := map[string]jobState{}
	for rows.Next() {
		var kind string
		var state jobState
		if err := rows.Scan(&kind, &state.Status, &state.Attempts, &state.Superseded); err != nil {
			t.Fatal(err)
		}
		states[kind] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return states
}

func waitForJobs(t *testing.T, pool *pgxpool.Pool, order uuid.UUID, want map[string]jobState) {
	t.Helper()
	var got map[string]jobState
	defer func() {
		if t.Failed() {
			t.Logf("jobs are %+v, want %+v", got, want)
		}
	}()
	Eventually(t, 10*time.Second, func() bool {
		got = jobStates(t, pool, order)
		return maps.Equal(got, want)
	})
}

func startNotification(t *testing.T, s *Stack, env ...string) *Process {
	t.Helper()
	p := s.Start(t, "notification", append([]string{
		"NOTIFICATION_WORKER_INTERVAL=25ms",
		"MOCK_NOTIFICATION_MIN_DELAY=1ms",
		"MOCK_NOTIFICATION_MAX_DELAY=1ms",
	}, env...)...)
	Eventually(t, 10*time.Second, func() bool {
		return bytes.Contains(p.Logs(t), []byte(`"notification consumer active"`))
	})
	return p
}

var (
	pendingJob    = jobState{Status: "PENDING"}
	supersededJob = jobState{Status: "SUPERSEDED", Superseded: true}
	deliveredJob  = jobState{Status: "DELIVERED", Attempts: 1}
)

// A worker that only scans when it starts leaves ingestion's decisions on show.
func TestNotificationSupersession(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool := openPool(t, s.DatabaseURL)

	t.Run("events in either order leave only current messages", func(t *testing.T) {
		notif := startNotification(t, s, "NOTIFICATION_WORKER_INTERVAL=1h")

		failed, late, refund, lateRefund, both := newSaleOrder(), newSaleOrder(), newSaleOrder(), newSaleOrder(), newSaleOrder()
		failed.publish(t, s, "PaymentFailed", 2, failed.first)
		failed.publish(t, s, "OrderCancelled", 3, uuid.Nil)

		late.publish(t, s, "OrderExpired", 3, uuid.Nil)
		late.publish(t, s, "PaymentFailed", 2, late.first)

		refund.publish(t, s, "RefundInitiated", 4, refund.first)
		refund.publish(t, s, "RefundCompleted", 5, refund.first)

		lateRefund.publish(t, s, "RefundCompleted", 5, lateRefund.first)
		lateRefund.publish(t, s, "RefundInitiated", 4, lateRefund.first)

		// A retry was confirmed, and the first attempt's late capture refunded.
		both.publish(t, s, "OrderConfirmed", 5, both.retry)
		both.publish(t, s, "RefundInitiated", 6, both.first)

		orders := []struct {
			order saleOrder
			want  map[string]jobState
		}{
			{failed, map[string]jobState{"PaymentFailed": supersededJob, "OrderCancelled": pendingJob}},
			{late, map[string]jobState{"PaymentFailed": supersededJob, "OrderExpired": pendingJob}},
			{refund, map[string]jobState{"RefundInitiated": supersededJob, "RefundCompleted": pendingJob}},
			{lateRefund, map[string]jobState{"RefundInitiated": supersededJob, "RefundCompleted": pendingJob}},
			{both, map[string]jobState{"OrderConfirmed": pendingJob, "RefundInitiated": pendingJob}},
		}
		for _, o := range orders {
			waitForJobs(t, pool, o.order.id, o.want)
		}

		notif.Restart(t, "NOTIFICATION_WORKER_INTERVAL=25ms")
		for _, o := range orders {
			current := 0
			for kind, state := range o.want {
				if state == pendingJob {
					o.want[kind] = deliveredJob
					current++
				}
			}
			waitForJobs(t, pool, o.order.id, o.want)
			if sent := mockDeliveriesForOrder(t, pool, o.order.id.String()); len(sent) != current {
				t.Fatalf("sent %+v, want %d messages", sent, current)
			}
		}
		notif.Stop(t)
	})

	t.Run("replicas deciding for one order at once take turns", func(t *testing.T) {
		const lockID = 8901
		replicas := []*Process{
			startNotification(t, s, "NOTIFICATION_WORKER_INTERVAL=1h"),
			startNotification(t, s, "NOTIFICATION_WORKER_INTERVAL=1h"),
		}
		pgExec(t, pool, `CREATE FUNCTION notification.hold_insert() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN PERFORM pg_advisory_xact_lock_shared(8901); RETURN NEW; END $$`)
		pgExec(t, pool, `CREATE TRIGGER hold_insert AFTER INSERT ON notification.deliveries
			FOR EACH ROW EXECUTE FUNCTION notification.hold_insert()`)
		defer pgExec(t, pool, `DROP FUNCTION notification.hold_insert CASCADE`)

		var orders []uuid.UUID
		for _, newerFirst := range []bool{false, true} {
			release := lockInTx(t, pool, `SELECT pg_advisory_xact_lock($1)`, lockID)
			o := newSaleOrder()
			older := func() { o.publish(t, s, "PaymentFailed", 2, o.first) }
			newer := func() { o.publish(t, s, "OrderConfirmed", 4, o.retry) }
			if newerFirst {
				older, newer = newer, older
			}
			older()
			newer()
			// Both replicas are inside their transaction, one way or another.
			Eventually(t, 4*time.Second, func() bool {
				var n int
				err := pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted`).Scan(&n)
				return err == nil && n == 2
			})
			release()
			waitForJobs(t, pool, o.id, map[string]jobState{"PaymentFailed": supersededJob, "OrderConfirmed": pendingJob})
			orders = append(orders, o.id)
		}
		// Leave nothing behind for the next worker to claim.
		replicas[1].Stop(t)
		replicas[0].Restart(t, "NOTIFICATION_WORKER_INTERVAL=25ms")
		for _, id := range orders {
			waitForJobs(t, pool, id, map[string]jobState{"PaymentFailed": supersededJob, "OrderConfirmed": deliveredJob})
		}
		replicas[0].Stop(t)
	})

	t.Run("a job claimed but not yet sent is checked again", func(t *testing.T) {
		const lockID = 8902
		gate := holdDeliveryStatus(t, pool, lockID, "PROCESSING")
		defer gate.drop(t, lockID)
		notif := startNotification(t, s)

		o := newSaleOrder()
		o.publish(t, s, "PaymentFailed", 2, o.first)
		Eventually(t, 10*time.Second, func() bool { return gate.waiting(t, lockID) == 1 })
		// Ingestion holds the order and waits for the claim's row.
		o.publish(t, s, "OrderExpired", 3, uuid.Nil)
		waitForBlocked(t, pool, "SupersedeJobs", 1)
		gate.open(t, lockID)

		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "SUPERSEDED", Attempts: 1, Superseded: true},
			"OrderExpired":  deliveredJob,
		})
		if sent := mockDeliveriesForOrder(t, pool, o.id.String()); len(sent) != 1 {
			t.Fatalf("a superseded message was sent: %+v", sent)
		}
		notif.Stop(t)
	})

	// Holding the provider's table keeps a send in flight.
	const holdProvider = `LOCK TABLE notification.mock_deliveries IN ACCESS EXCLUSIVE MODE`
	overtake := func(t *testing.T) (o saleOrder) {
		t.Helper()
		o = newSaleOrder()
		o.publish(t, s, "PaymentFailed", 2, o.first)
		waitForBlocked(t, pool, "GetMockDelivery", 1)
		o.publish(t, s, "OrderExpired", 3, uuid.Nil)
		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "PROCESSING", Attempts: 1, Superseded: true},
			"OrderExpired":  pendingJob,
		})
		return o
	}

	t.Run("a send that succeeds after being overtaken is recorded as delivered", func(t *testing.T) {
		notif := startNotification(t, s, "NOTIFICATION_DELIVERY_TIMEOUT=20s")
		release := lockInTx(t, pool, holdProvider)
		o := overtake(t)
		release()
		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "DELIVERED", Attempts: 1, Superseded: true},
			"OrderExpired":  deliveredJob,
		})
		notif.Stop(t)
	})

	t.Run("a send that fails after being overtaken is never retried", func(t *testing.T) {
		notif := startNotification(t, s, "NOTIFICATION_DELIVERY_TIMEOUT=20s",
			"NOTIFICATION_RETRY_BASE=20ms", "NOTIFICATION_RETRY_CAP=20ms", "MOCK_NOTIFICATION_FAIL_FIRST=1")
		release := lockInTx(t, pool, holdProvider)
		o := overtake(t)
		release()
		// The newer message fails once too, and is retried.
		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "SUPERSEDED", Attempts: 1, Superseded: true},
			"OrderExpired":  {Status: "DELIVERED", Attempts: 2},
		})
		notif.Stop(t)
	})

	t.Run("a dead worker's overtaken job is not sent by its successor", func(t *testing.T) {
		notif := startNotification(t, s, "NOTIFICATION_DELIVERY_TIMEOUT=20s", "NOTIFICATION_LEASE=2s")
		release := lockInTx(t, pool, holdProvider)
		o := overtake(t)
		notif.Kill(t)
		release()
		notif.Restart(t)
		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "SUPERSEDED", Attempts: 2, Superseded: true},
			"OrderExpired":  deliveredJob,
		})
		if sent := mockDeliveriesForOrder(t, pool, o.id.String()); len(sent) != 1 {
			t.Fatalf("a superseded message was sent: %+v", sent)
		}
		notif.Stop(t)
	})

	// Replay must be able to tell that a dead letter is out of date.
	t.Run("a dead letter is marked when its order moves on", func(t *testing.T) {
		notif := startNotification(t, s, "MOCK_NOTIFICATION_MODE=permanent_failure")
		o := newSaleOrder()
		o.publish(t, s, "PaymentFailed", 2, o.first)
		waitForJobs(t, pool, o.id, map[string]jobState{"PaymentFailed": {Status: "DEAD_LETTER", Attempts: 1}})
		o.publish(t, s, "OrderExpired", 3, uuid.Nil)
		waitForJobs(t, pool, o.id, map[string]jobState{
			"PaymentFailed": {Status: "DEAD_LETTER", Attempts: 1, Superseded: true},
			"OrderExpired":  {Status: "DEAD_LETTER", Attempts: 1},
		})
		notif.Stop(t)
	})
}
