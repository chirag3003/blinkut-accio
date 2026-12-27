package integration

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/jackc/pgx/v5/pgconn"
	amqp "github.com/rabbitmq/amqp091-go"
)

const inventoryStream = "inventory.stream"

func versions(evs []events.Envelope) []int64 {
	var out []int64
	for _, e := range evs {
		out = append(out, e.AggregateVersion)
	}
	return out
}

func TestRelay(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL

	t.Run("committed stock changes reach the stream in order, refused ones do not", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "milk", 5, 3)
		Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 2), 200, "")
		Reserve(t, gw, users[1].Token, "", reserveBody("s1", "milk", 4), 409, "INSUFFICIENT_STOCK")
		Reserve(t, gw, users[2].Token, "", reserveBody("s1", "milk", 3), 200, "")
		got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 3)), "s1", "milk")
		want := StockEvents(t, sale.Pool, "s1", "milk")
		if len(got) != 3 || len(want) != 3 {
			t.Fatalf("want 3 events, got %d on the stream and %d in the outbox", len(got), len(want))
		}
		for i := range got {
			if got[i].EventID != want[i].EventID || got[i].AggregateVersion != int64(i+1) {
				t.Fatalf("event %d: want %+v, got %+v", i, want[i], got[i])
			}
		}
	})

	t.Run("a rolled-back event is never published", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "rollback", 5, 1)
		tx, err := sale.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(), copyStockEvent, "s1", "rollback", 2); err != nil {
			t.Fatal(err)
		}
		// Another aggregate is published while the transaction is open.
		EvalSetup(t, gw, "s1", "during", 5, 1)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "during", 1))
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		EvalSetup(t, gw, "s1", "after", 5, 1)
		got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "after", 1)), "s1", "rollback")
		if !slices.Equal(versions(got), []int64{1}) {
			t.Fatalf("unexpected versions %v", versions(got))
		}
	})

	t.Run("more aggregates than one batch holds are all published in order", func(t *testing.T) {
		EvalSetup(t, gw, "many", "template", 5, 1)
		if _, err := sale.Pool.Exec(t.Context(), `
			INSERT INTO inventory.outbox_events
				(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
			SELECT id, aggregate_type, key, version, event_type, routing_key,
				payload || jsonb_build_object('event_id', id, 'aggregate_id', key, 'aggregate_version', version)
			FROM inventory.outbox_events, generate_series(1, 250) store, generate_series(1, 3) version,
				LATERAL (SELECT gen_random_uuid() AS id, jsonb_build_object('store_id', 'many-' || store, 'product_id', 'p') AS key
				         WHERE store + version > 0) ids
			WHERE aggregate_id = '{"store_id":"many","product_id":"template"}'`); err != nil {
			t.Fatal(err)
		}
		got := make(map[string][]int64)
		complete := 0
		ReadStream(t, s, inventoryStream, 30*time.Second, func(env events.Envelope) bool {
			if env.AggregateType == events.HeartbeatAggregate {
				return false
			}
			key := string(env.AggregateID)
			if got[key] = append(got[key], env.AggregateVersion); slices.Equal(got[key], []int64{1, 2, 3}) {
				complete++
			}
			return complete == 251 // Milk above has three versions too.
		})
	})

	t.Run("a relay that loses its database session competes again", func(t *testing.T) {
		// One relay leads each outbox table; this kills the inventory one.
		tag, err := sale.Pool.Exec(t.Context(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name = 'outbox-relay:inventory.outbox_events'`)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("want one relay session, got %d %v", tag.RowsAffected(), err)
		}
		EvalSetup(t, gw, "s1", "session", 5, 1)
		ReadStream(t, s, inventoryStream, 15*time.Second, StockVersion("s1", "session", 1))
	})
}

// copyStockEvent adds a version of a stock row's first event to the outbox.
const copyStockEvent = `
	INSERT INTO inventory.outbox_events
		(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
	SELECT id, aggregate_type, aggregate_id, $3, event_type, routing_key,
		payload || jsonb_build_object('event_id', id, 'aggregate_version', $3::bigint)
	FROM inventory.outbox_events, (SELECT gen_random_uuid() AS id) ids
	WHERE aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text) AND aggregate_version = 1`

func TestRelayBrokerOutage(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	// With one attempt, anything that spends the event's budget loses it.
	sale := StartSale(t, s, 1, "OUTBOX_MAX_ATTEMPTS=1", "OUTBOX_CONFIRM_TIMEOUT=5s")
	gw := sale.Gateways[0].URL

	t.Run("Reservations succeed without the broker and are published after it recovers", func(t *testing.T) {
		const n = 20
		users := EvalSetup(t, gw, "s1", "milk", n+5, n)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))
		// Not a kill: RabbitMQ 4.4 cannot recover its first stream if it crashes
		// within half a second of creating it.
		s.docker(t, "stop", "rabbitmq")
		for _, u := range users[:n/2] {
			Reserve(t, gw, u.Token, "", reserveBody("s1", "milk", 1), 200, "")
		}
		// A restart does not need the broker either. The poll interval shows that
		// the relay does not pause while one aggregate has more versions.
		sale.Inventories[0].Restart(t, "OUTBOX_POLL_MIN=1m", "OUTBOX_POLL_MAX=1m")
		sale.Gateways[0].Restart(t)
		for _, u := range users[n/2:] {
			Reserve(t, gw, u.Token, "", reserveBody("s1", "milk", 1), 200, "")
		}
		s.RestartDependency(t, "rabbitmq")
		got := OfStock(ReadStream(t, s, inventoryStream, 30*time.Second, StockVersion("s1", "milk", n+1)), "s1", "milk")
		// A publication interrupted by the crash may appear twice.
		if v := slices.Compact(versions(got)); len(v) != n+1 || !slices.IsSorted(v) {
			t.Fatalf("unexpected versions %v", v)
		}
		CheckStock(t, sale.Pool, "s1", "milk", n+5)
		// Heartbeats go through the outbox too. After a long outage the listing
		// is UNKNOWN until a new one arrives, which a relay polling once a minute
		// would hold back.
		sale.Inventories[0].Restart(t, "OUTBOX_POLL_MIN=50ms", "OUTBOX_POLL_MAX=200ms")
		sale.Gateways[0].Restart(t)
		WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 5)
	})

	t.Run("a broker crash loses and reorders nothing", func(t *testing.T) {
		sale.Inventories[0].Restart(t, "OUTBOX_POLL_MIN=50ms", "OUTBOX_POLL_MAX=200ms")
		sale.Gateways[0].Restart(t)
		EvalSetup(t, gw, "s1", "bread", 5, 1)
		s.KillDependency(t, "rabbitmq")
		user := EvalSetup(t, gw, "s1", "bread", 5, 1)[0]
		Reserve(t, gw, user.Token, "", reserveBody("s1", "bread", 1), 200, "")
		s.RestartDependency(t, "rabbitmq")
		got := OfStock(ReadStream(t, s, inventoryStream, 30*time.Second, StockVersion("s1", "bread", 3)), "s1", "bread")
		if v := slices.Compact(versions(got)); !slices.Equal(v, []int64{1, 2, 3}) {
			t.Fatalf("unexpected versions %v", v)
		}
	})

	t.Run("a missing confirmation is retried and holds no row lock", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "warm", 5, 1)
		ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "warm", 1))
		// The stream can hold the event before the relay has its confirmation. A
		// pause in between would cost the relay its connection, and it could not
		// claim the next event.
		Eventually(t, 10*time.Second, func() bool {
			return StockOutboxRow(t, sale.Pool, "s1", "warm", 1).Status == "PUBLISHED"
		})
		s.docker(t, "pause", "rabbitmq")
		EvalSetup(t, gw, "s1", "eggs", 5, 1)
		Eventually(t, 10*time.Second, func() bool {
			return StockOutboxRow(t, sale.Pool, "s1", "eggs", 1).Status == "PUBLISHING"
		})
		_, err := sale.Pool.Exec(t.Context(), `SELECT 1 FROM inventory.outbox_events
			WHERE aggregate_id = '{"store_id":"s1","product_id":"eggs"}' FOR UPDATE NOWAIT`)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			t.Fatalf("row is locked while the broker has the event: %v", err)
		}
		Eventually(t, 30*time.Second, func() bool {
			r := StockOutboxRow(t, sale.Pool, "s1", "eggs", 1)
			return r.Status == "PENDING" && r.LastError != ""
		})
		s.docker(t, "unpause", "rabbitmq")
		ReadStream(t, s, inventoryStream, 30*time.Second, StockVersion("s1", "eggs", 1))
	})
}

func TestRelayRouting(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, "OUTBOX_MAX_ATTEMPTS=1")
	gw := sale.Gateways[0].URL
	EvalSetup(t, gw, "s1", "warm", 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "warm", 1))

	t.Run("the documented topology is declared", func(t *testing.T) {
		WithBroker(t, s, func(ch *amqp.Channel) error {
			for name, limit := range map[string]int64{
				"inventory": 5368709120, "catalog": 1073741824, "checkout": 3221225472,
			} {
				if err := ch.ExchangeDeclarePassive(name+".events", "topic", true, false, false, false, nil); err != nil {
					return err
				}
				if _, err := ch.QueueDeclarePassive(name+".stream", true, false, false, false, nil); err != nil {
					return err
				}
				// RabbitMQ refuses this unless the existing limits are the same.
				if _, err := ch.QueueDeclare(name+".stream", true, false, false, false, amqp.Table{
					"x-queue-type": "stream", "x-max-age": "7D", "x-max-length-bytes": limit,
				}); err != nil {
					return fmt.Errorf("%s limits: %w", name, err)
				}
			}
			if _, err := ch.QueueDeclarePassive("notification.queue", true, false, false, false, nil); err != nil {
				return err
			}
			if err := ch.Confirm(false); err != nil {
				return err
			}
			for _, key := range []string{"order.created", "order.confirmed", "payment.failed", "order.expired",
				"order.cancelled", "refund.initiated", "refund.completed"} {
				if err := publishText(ch, "checkout.events", key); err != nil {
					return err
				}
			}
			for _, want := range []string{"order.confirmed", "payment.failed", "order.expired",
				"order.cancelled", "refund.initiated", "refund.completed"} {
				if d, ok, err := ch.Get("notification.queue", true); err != nil || !ok || string(d.Body) != want {
					return fmt.Errorf("notification.queue: want %s, got %q %v", want, d.Body, err)
				}
			}
			if d, ok, err := ch.Get("notification.queue", true); err != nil || ok {
				return fmt.Errorf("notification.queue: unexpected %q %v", d.Body, err)
			}
			// Streams have no Get. A mandatory publish shows their "#" binding.
			for _, exchange := range []string{"catalog.events", "checkout.events"} {
				if err := publishText(ch, exchange, "any.key"); err != nil {
					return err
				}
			}
			return nil
		})
	})

	t.Run("an unroutable event is kept, and published once the route is repaired", func(t *testing.T) {
		WithBroker(t, s, func(ch *amqp.Channel) error {
			return ch.QueueUnbind(inventoryStream, "#", "inventory.events", nil)
		})
		EvalSetup(t, gw, "s1", "returned", 5, 1)
		ReadStream(t, s, inventoryStream, 15*time.Second, StockVersion("s1", "returned", 1))
	})

	t.Run("a missing exchange is repaired", func(t *testing.T) {
		WithBroker(t, s, func(ch *amqp.Channel) error {
			return ch.ExchangeDelete("inventory.events", false, false)
		})
		EvalSetup(t, gw, "s1", "exchange", 5, 1)
		ReadStream(t, s, inventoryStream, 15*time.Second, StockVersion("s1", "exchange", 1))
	})
}

func publishText(ch *amqp.Channel, exchange, key string) error {
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	confirm, err := ch.PublishWithDeferredConfirm(exchange, key, true, false, amqp.Publishing{Body: []byte(key)})
	if err != nil {
		return err
	}
	if !confirm.Wait() {
		return fmt.Errorf("%s %s: not confirmed", exchange, key)
	}
	select {
	case <-returns:
		return fmt.Errorf("%s %s: no route", exchange, key)
	default:
		return nil
	}
}
