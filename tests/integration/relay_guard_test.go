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

	t.Run("a NACK beside a routing failure spends no attempt", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "refused", 5, 1)
		EvalSetup(t, gw, "s1", "returned", 5, 1)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "returned", 1))
		WithBroker(t, s, func(ch *amqp.Channel) error {
			if _, err := ch.QueueDeclare("refuse", true, false, false, false, amqp.Table{
				"x-max-length": 0, "x-overflow": "reject-publish",
			}); err != nil {
				return err
			}
			if err := ch.QueueBind("refuse", "stock.initialized", "inventory.events", false, nil); err != nil {
				return err
			}
			if err := ch.QueueUnbind("tap", "#", "inventory.events", nil); err != nil {
				return err
			}
			return ch.QueueUnbind(inventoryStream, "#", "inventory.events", nil)
		})
		// One transaction, so that one batch holds both.
		if _, err := sale.Pool.Exec(t.Context(), `
			INSERT INTO inventory.outbox_events
				(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
			SELECT id, aggregate_type, aggregate_id, 2, event_type,
				CASE WHEN aggregate_id->>'product_id' = 'refused' THEN routing_key ELSE 'stock.other' END,
				payload || jsonb_build_object('event_id', id, 'aggregate_version', 2)
			FROM inventory.outbox_events, LATERAL (SELECT gen_random_uuid() AS id WHERE aggregate_version > 0) ids
			WHERE aggregate_id->>'product_id' IN ('refused', 'returned')`); err != nil {
			t.Fatal(err)
		}
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "returned", 2))
		Eventually(t, 10*time.Second, func() bool {
			return StockOutboxRow(t, sale.Pool, "s1", "refused", 2).Status == "DEAD_LETTER"
		})
		WithBroker(t, s, func(ch *amqp.Channel) error {
			_, err := ch.QueueDelete("refuse", false, false, false)
			return err
		})
		EvalSetup(t, gw, "s1", "sentinel", 5, 1)
		all := ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "sentinel", 1))
		// The stream keeps a refused event once per attempt made with its binding.
		if v := versions(OfStock(all, "s1", "refused")); !slices.Equal(v, []int64{1, 2, 2}) {
			t.Fatalf("want both attempts made with intact routing, got versions %v", v)
		}
	})

	t.Run("no order event is published past a missing notification binding", func(t *testing.T) {
		broker, err := rabbitmq.New(s.RabbitMQURL, 5*time.Second, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		relay, err := outbox.New(s.DatabaseURL, broker, "checkout.outbox_events", rabbitmq.CheckoutExchange)
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); relay.Run(ctx) }()
		t.Cleanup(func() { stop(); <-done })
		orderID := uuid.New()
		expire := func(version int64) string {
			t.Helper()
			env, err := events.NewOrderCreated(version, events.OrderEventData{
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
			if _, err := sale.Pool.Exec(t.Context(), `INSERT INTO checkout.outbox_events
				(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
				VALUES ($1, 'order', $2, $3, 'OrderExpired', 'order.expired', $4)`,
				env.EventID, []byte(env.AggregateID), version, payload); err != nil {
				t.Fatal(err)
			}
			return env.EventID.String()
		}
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
			queued(expire(1))
			if err := ch.QueueUnbind("notification.queue", "order.expired", "checkout.events", nil); err != nil {
				return err
			}
			queued(expire(2))
			return nil
		})
	})
}

func TestRelayInvalidEvents(t *testing.T) {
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

func endRelaySession(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), `SELECT pg_terminate_backend(l.pid) FROM pg_locks l
		JOIN pg_stat_activity a USING (pid)
		WHERE l.locktype = 'advisory' AND l.granted AND a.application_name = 'outbox-relay'`); err != nil {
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
