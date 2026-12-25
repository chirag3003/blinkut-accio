package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"syscall"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/outbox"
	"blinkut/internal/rabbitmq"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// A second queue on the exchange hides a missing required binding from
// mandatory publishing: the broker confirms the event without returning it.
// Not parallel: subtest calls t.Setenv.
func TestRelayRequiredRoutes(t *testing.T) {
	s := NewStack(t)
	sale := StartSale(t, s, 1, "OUTBOX_MAX_ATTEMPTS=2")
	gw := sale.Gateways[0].URL

	t.Run("no event is published past a missing stream binding", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "milk", 5, 1)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))
		WithBroker(t, s, func(ch *amqp.Channel) error {
			if _, err := ch.QueueDeclare("tap", true, false, false, false, nil); err != nil {
				return err
			}
			if err := ch.QueueBind("tap", "#", "inventory.events", false, nil); err != nil {
				return err
			}
			return ch.QueueUnbind(inventoryStream, "#", "inventory.events", nil)
		})
		EvalSetup(t, gw, "s1", "milk", 5, 1)
		got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 2)), "s1", "milk")
		if !slices.Equal(versions(got), []int64{1, 2}) {
			t.Fatalf("unexpected versions %v", versions(got))
		}
	})

	t.Run("a NACK beside a returned event spends no attempt", func(t *testing.T) {
		// An exchange of its own, which no topology repair touches: "order.expired"
		// is refused by a full queue and "order.nomatch" matches nothing.
		WithBroker(t, s, func(ch *amqp.Channel) error {
			if err := ch.ExchangeDeclare("guard.events", "topic", false, false, false, false, nil); err != nil {
				return err
			}
			for name, args := range map[string]amqp.Table{
				"guard.refuse": {"x-max-length": 0, "x-overflow": "reject-publish"},
				"guard.copies": nil,
			} {
				if _, err := ch.QueueDeclare(name, true, false, false, false, args); err != nil {
					return err
				}
				if err := ch.QueueBind(name, "order.expired", "guard.events", false, nil); err != nil {
					return err
				}
			}
			return nil
		})
		// Both rows exist before the relay starts, so one batch holds them.
		refused := addExpiredOrder(t, sale.Pool, "order.expired")
		returned := addExpiredOrder(t, sale.Pool, "order.nomatch")
		t.Setenv("OUTBOX_MAX_ATTEMPTS", "2")
		startCheckoutRelay(t, s, "guard.events")

		WithBroker(t, s, func(ch *amqp.Channel) error {
			// Each batch leaves one copy of the refused event here.
			copies := 0
			Eventually(t, 15*time.Second, func() bool {
				d, ok, err := ch.Get("guard.copies", true)
				if err != nil {
					t.Fatal(err)
				}
				if ok && d.MessageId == refused {
					copies++
				}
				return copies == 3
			})
			for id, reason := range map[string]string{
				refused: "publication outcome unknown", returned: "no route from the exchange",
			} {
				Eventually(t, 10*time.Second, func() bool { return checkoutRow(t, sale.Pool, id).LastError == reason })
				if r := checkoutRow(t, sale.Pool, id); r.Attempts != 0 {
					t.Fatalf("spent an attempt: %+v", r)
				}
			}
			// Without the return, the same refusal counts against its event.
			return ch.QueueBind("guard.copies", "order.nomatch", "guard.events", false, nil)
		})
		Eventually(t, 15*time.Second, func() bool { return checkoutRow(t, sale.Pool, refused).Status == "DEAD_LETTER" })
		if r := checkoutRow(t, sale.Pool, refused); r.LastError != "rejected by the broker" {
			t.Fatalf("the broker did not NACK: %+v", r)
		}
		Eventually(t, 10*time.Second, func() bool { return checkoutRow(t, sale.Pool, returned).Status == "PUBLISHED" })
		if r := checkoutRow(t, sale.Pool, returned); r.Attempts != 0 {
			t.Fatalf("spent an attempt: %+v", r)
		}
	})

	t.Run("no order event is published past a missing notification binding", func(t *testing.T) {
		startCheckoutRelay(t, s, rabbitmq.CheckoutExchange)
		orderExpired := func() string { return addExpiredOrder(t, sale.Pool, "order.expired") }
		WithBroker(t, s, func(ch *amqp.Channel) error {
			queued := func(id string) {
				t.Helper()
				Eventually(t, 10*time.Second, func() bool {
					d, ok, err := ch.Get("notification.queue", true)
					if err != nil {
						t.Fatal(err)
					}
					if ok && d.MessageId != id {
						t.Fatalf("want event %s, got %s", id, d.MessageId)
					}
					return ok
				})
			}
			queued(orderExpired())
			if err := ch.QueueUnbind("notification.queue", "order.expired", "checkout.events", nil); err != nil {
				return err
			}
			queued(orderExpired())
			return nil
		})
	})

	t.Run("no event is published to a classic queue that replaced a stream", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "replaced", 5, 1)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "replaced", 1))
		WithBroker(t, s, func(ch *amqp.Channel) error {
			if _, err := ch.QueueDelete(inventoryStream, false, false, false); err != nil {
				return err
			}
			_, err := ch.QueueDeclare(inventoryStream, true, false, false, false, nil)
			return err
		})
		EvalSetup(t, gw, "s1", "replaced", 5, 1)
		logged := []byte("declare stream inventory.stream")
		Eventually(t, 10*time.Second, func() bool {
			status := StockOutboxRow(t, sale.Pool, "s1", "replaced", 2).Status
			if status == "PUBLISHED" {
				t.Fatal("published although the stream is gone")
			}
			return status == "PENDING" && bytes.Contains(sale.Inventories[0].Logs(t), logged)
		})
		if r := StockOutboxRow(t, sale.Pool, "s1", "replaced", 2); r.Attempts != 0 {
			t.Fatalf("spent an attempt: %+v", r)
		}
		WithBroker(t, s, func(ch *amqp.Channel) error {
			queued, err := ch.QueueDelete(inventoryStream, false, false, false)
			if queued != 0 {
				t.Fatalf("%d events reached the classic queue", queued)
			}
			return err
		})
		ReadStream(t, s, inventoryStream, 30*time.Second, StockVersion("s1", "replaced", 2))
	})
}

func TestRelayInvalidEvents(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	for _, product := range []string{"no-data", "bad-data", "long-key", "huge", "long-id", "unrelated"} {
		EvalSetup(t, gw, "s1", product, 5, 1)
	}
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "unrelated", 1))
	if _, err := sale.Pool.Exec(t.Context(), `
		INSERT INTO inventory.outbox_events
			(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
		SELECT id, aggregate_type, aggregate_id, 2, event_type,
			CASE WHEN product = 'long-key' THEN repeat('k', 256) ELSE routing_key END,
			CASE product
				WHEN 'no-data' THEN next - 'data'
				WHEN 'bad-data' THEN next || '{"data": {"available_qty": -1}}'
				WHEN 'long-id' THEN next || jsonb_build_object('correlation_id', repeat('c', 256))
				WHEN 'huge' THEN next || jsonb_build_object('correlation_id', repeat('c', 17 << 20))
				ELSE next END
		FROM inventory.outbox_events,
			LATERAL (SELECT gen_random_uuid() AS id, aggregate_id->>'product_id' AS product) a,
			LATERAL (SELECT payload || jsonb_build_object('event_id', id, 'aggregate_version', 2) AS next) b`); err != nil {
		t.Fatal(err)
	}
	for _, product := range []string{"no-data", "bad-data", "long-key", "huge"} {
		Eventually(t, 10*time.Second, func() bool {
			return StockOutboxRow(t, sale.Pool, "s1", product, 2).Status == "DEAD_LETTER"
		})
		if r := StockOutboxRow(t, sale.Pool, "s1", product, 2); r.Attempts != 1 || r.LastError == "" {
			t.Fatalf("%s: unexpected dead letter %+v", product, r)
		}
	}
	// Valid by the contract: only the AMQP property cannot carry this ID.
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "long-id", 2))
	all := ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "unrelated", 2))
	for _, product := range []string{"no-data", "bad-data", "long-key", "huge"} {
		if v := versions(OfStock(all, "s1", product)); !slices.Equal(v, []int64{1}) {
			t.Fatalf("%s: published versions %v", product, v)
		}
	}
	if logs := sale.Inventories[0].Logs(t); bytes.Contains(logs, []byte("rabbitmq unavailable")) {
		t.Fatalf("an invalid event cost the connection: %s", logs)
	}
}

func TestRelayStaleLeader(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, "OUTBOX_LEASE=3s", "OUTBOX_CONFIRM_TIMEOUT=1s")
	leader := sale.Inventories[0]
	gw := sale.Gateways[0].URL
	EvalSetup(t, gw, "s1", "milk", 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))
	standby := s.Start(t, "inventory", append(InternalAuthEnv(), "OUTBOX_LEASE=3s", "OUTBOX_CONFIRM_TIMEOUT=1s")...)

	// Freeze the leader's process while its claim commits. Whether it still reads
	// the claim after waking up is a race with its own lease timer, so this can
	// pass without the guard. TestRelayStalledLeader is the deterministic case.
	gate := HoldOutbox(t, sale.Pool, "PUBLISHING")
	if _, err := sale.Pool.Exec(t.Context(), copyStockEvent, "s1", "milk", 2); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 10*time.Second, func() bool { return gate.Waiting(t) == 1 })
	signal := func(sig syscall.Signal) {
		t.Helper()
		if err := leader.cmd.Process.Signal(sig); err != nil {
			t.Fatal(err)
		}
	}
	signal(syscall.SIGSTOP)
	frozen := true
	t.Cleanup(func() {
		if frozen {
			signal(syscall.SIGCONT)
		}
	})
	gate.Open(t)
	Eventually(t, 10*time.Second, func() bool {
		return StockOutboxRow(t, sale.Pool, "s1", "milk", 2).Status == "PUBLISHING"
	})
	// Its database session ends, so the standby takes over and publishes.
	endRelaySession(t, sale.Pool)
	ReadStream(t, s, inventoryStream, 15*time.Second, StockVersion("s1", "milk", 2))
	if !RelayActive(t, standby) {
		t.Fatal("the standby did not take over")
	}

	signal(syscall.SIGCONT)
	frozen = false
	Eventually(t, 10*time.Second, func() bool {
		return bytes.Contains(leader.Logs(t), []byte("competing for leadership again"))
	})
	if _, err := sale.Pool.Exec(t.Context(), copyStockEvent, "s1", "milk", 3); err != nil {
		t.Fatal(err)
	}
	got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 3)), "s1", "milk")
	if !slices.Equal(versions(got), []int64{1, 2, 3}) {
		t.Fatalf("the stale leader published after losing leadership: %v", versions(got))
	}
}

func TestRelayStalledLeader(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	proxy := NewBrokerProxy(t, s)
	env := []string{"OUTBOX_LEASE=3s", "OUTBOX_CONFIRM_TIMEOUT=1s"}
	sale := StartSale(t, s, 1, append(env, "RABBITMQ_URL="+proxy.URL)...)
	EvalSetup(t, sale.Gateways[0].URL, "s1", "milk", 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))
	standby := s.Start(t, "inventory", append(InternalAuthEnv(), env...)...)

	// The leader blocks on the large events and has not started on milk yet.
	proxy.Stall()
	tx, err := sale.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), largeStockEvents); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), copyStockEvent, "s1", "milk", 2); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 10*time.Second, func() bool {
		return StockOutboxRow(t, sale.Pool, "s1", "milk", 2).Status == "PUBLISHING"
	})
	endRelaySession(t, sale.Pool)
	ReadStream(t, s, inventoryStream, 20*time.Second, StockVersion("s1", "milk", 2))
	if !RelayActive(t, standby) {
		t.Fatal("the standby did not take over")
	}
	proxy.Resume()
	Eventually(t, 10*time.Second, func() bool {
		return bytes.Contains(sale.Inventories[0].Logs(t), []byte("competing for leadership again"))
	})
	if _, err := sale.Pool.Exec(t.Context(), copyStockEvent, "s1", "milk", 3); err != nil {
		t.Fatal(err)
	}
	got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 3)), "s1", "milk")
	if !slices.Equal(versions(got), []int64{1, 2, 3}) {
		t.Fatalf("the stalled leader started a publish after losing leadership: %v", versions(got))
	}
}

// startCheckoutRelay relays checkout's outbox to exchange until the test ends.
func startCheckoutRelay(t *testing.T, s *Stack, exchange string) {
	t.Helper()
	broker, err := rabbitmq.New(s.RabbitMQURL, 5*time.Second, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.New(s.DatabaseURL, broker, "checkout.outbox_events", exchange)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); relay.Run(ctx) }()
	t.Cleanup(func() { stop(); <-done })
}

// addExpiredOrder writes one order's OrderExpired event and returns its ID.
func addExpiredOrder(t *testing.T, pool *pgxpool.Pool, routingKey string) string {
	t.Helper()
	orderID := uuid.New()
	env, err := events.NewOrderCreated(1, events.OrderEventData{
		OrderID: orderID, UserID: uuid.New(), ReservationID: uuid.New(), StoreID: "s1", ProductID: "milk",
		ProductName: "Milk", Qty: 1, UnitPrice: 100, Amount: 100, Currency: "INR",
	}, "corr", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	env.EventType = "OrderExpired"
	payload, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `INSERT INTO checkout.outbox_events
		(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
		VALUES ($1, 'order', $2, 1, 'OrderExpired', $3, $4)`,
		env.EventID, []byte(env.AggregateID), routingKey, payload); err != nil {
		t.Fatal(err)
	}
	return env.EventID.String()
}

func checkoutRow(t *testing.T, pool *pgxpool.Pool, eventID string) (r OutboxRow) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT status, COALESCE(last_error, ''), attempt_count
		FROM checkout.outbox_events WHERE event_id = $1`, eventID).Scan(&r.Status, &r.LastError, &r.Attempts); err != nil {
		t.Fatal(err)
	}
	return r
}

func endRelaySession(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), `SELECT pg_terminate_backend(l.pid) FROM pg_locks l
		JOIN pg_stat_activity a USING (pid)
		WHERE l.locktype = 'advisory' AND l.granted AND a.application_name LIKE 'outbox-relay%'`); err != nil {
		t.Fatal(err)
	}
}

// largeStockEvents adds five events which together exceed the socket buffers
// between a relay and the broker. They sort before the events of store s1.
const largeStockEvents = `
	INSERT INTO inventory.outbox_events
		(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
	SELECT id, aggregate_type, key, 1, event_type, routing_key, payload || jsonb_build_object(
		'event_id', id, 'aggregate_id', key, 'aggregate_version', 1, 'correlation_id', repeat('c', 4 << 20))
	FROM inventory.outbox_events, generate_series(1, 5) n, LATERAL (SELECT gen_random_uuid() AS id,
		jsonb_build_object('store_id', 'blocked', 'product_id', n::text) AS key) ids
	WHERE aggregate_id = '{"store_id":"s1","product_id":"milk"}'`

func TestRelayBlockedWrite(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, "OUTBOX_CONFIRM_TIMEOUT=2s")
	EvalSetup(t, sale.Gateways[0].URL, "s1", "milk", 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))
	s.docker(t, "pause", "rabbitmq")
	if _, err := sale.Pool.Exec(t.Context(), largeStockEvents); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 8*time.Second, func() bool {
		return StockOutboxRow(t, sale.Pool, "blocked", "5", 1).LastError != ""
	})
	s.docker(t, "unpause", "rabbitmq")
	ReadStream(t, s, inventoryStream, 30*time.Second, StockVersion("blocked", "5", 1))
	if r := StockOutboxRow(t, sale.Pool, "blocked", "5", 1); r.Attempts != 0 {
		t.Fatalf("the outage spent attempts: %+v", r)
	}
}
