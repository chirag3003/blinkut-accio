package integration

import (
	"fmt"
	"slices"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRelayFailover(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 2, "OUTBOX_LEASE=3s", "OUTBOX_CONFIRM_TIMEOUT=1s")
	leader, standby := 0, 1
	Eventually(t, 10*time.Second, func() bool {
		a, b := RelayActive(t, sale.Inventories[0]), RelayActive(t, sale.Inventories[1])
		if a && b {
			t.Fatal("two active relays")
		}
		if b {
			leader, standby = 1, 0
		}
		return a || b
	})
	gw := sale.Gateways[standby].URL
	user := EvalSetup(t, gw, "s1", "milk", 5, 1)[0]
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))

	// Hold the leader between the broker's confirmation and its own commit.
	gate := HoldOutbox(t, sale.Pool, "PUBLISHED")
	Reserve(t, gw, user.Token, "", reserveBody("s1", "milk", 1), 200, "")
	EvalSetup(t, gw, "s1", "milk", 5, 1) // Versions 3 and 4.
	Eventually(t, 10*time.Second, func() bool { return gate.Waiting(t) == 1 })
	if RelayActive(t, sale.Inventories[standby]) {
		t.Fatal("the standby became active beside a live leader")
	}
	sale.Inventories[leader].Kill(t)
	Eventually(t, 10*time.Second, func() bool { return gate.Waiting(t) == 0 }) // PostgreSQL noticed the crash.
	gate.Open(t)

	got := OfStock(ReadStream(t, s, inventoryStream, 20*time.Second, StockVersion("s1", "milk", 4)), "s1", "milk")
	if v := versions(got); !slices.Equal(v, []int64{1, 2, 2, 3, 4}) {
		t.Fatalf("want version 2 published by both relays, got versions %v", v)
	}
	if got[1].EventID != got[2].EventID {
		t.Fatalf("the retry changed the event ID: %s, %s", got[1].EventID, got[2].EventID)
	}
	if !RelayActive(t, sale.Inventories[standby]) {
		t.Fatal("the standby did not report taking over")
	}
	CheckStock(t, sale.Pool, "s1", "milk", 5)
}

func TestRelayBlockedAggregate(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, "OUTBOX_RETRY_MAX=200ms", "OUTBOX_CLEANUP_INTERVAL=200ms")
	gw := sale.Gateways[0].URL
	user := EvalSetup(t, gw, "s1", "milk", 5, 1)[0]
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 1))

	// A full queue makes the broker refuse one kind of event.
	WithBroker(t, s, func(ch *amqp.Channel) error {
		if _, err := ch.QueueDeclare("refuse", true, false, false, false, amqp.Table{
			"x-max-length": 0, "x-overflow": "reject-publish",
		}); err != nil {
			return err
		}
		return ch.QueueBind("refuse", "stock.reserved", "inventory.events", false, nil)
	})
	Reserve(t, gw, user.Token, "", reserveBody("s1", "milk", 2), 200, "") // Version 2 is refused.
	EvalSetup(t, gw, "s1", "milk", 5, 1)                                  // Versions 3 and 4 are not.
	Eventually(t, 10*time.Second, func() bool {
		return StockOutboxRow(t, sale.Pool, "s1", "milk", 2).Attempts > 0
	})
	EvalSetup(t, gw, "s1", "bread", 5, 1)
	ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "bread", 1))

	Eventually(t, 20*time.Second, func() bool {
		return StockOutboxRow(t, sale.Pool, "s1", "milk", 2).Status == "DEAD_LETTER"
	})
	if r := StockOutboxRow(t, sale.Pool, "s1", "milk", 2); r.Attempts != 10 || r.LastError == "" {
		t.Fatalf("unexpected dead letter: %+v", r)
	}
	if evs := StockEvents(t, sale.Pool, "s1", "milk"); len(evs) != 4 || evs[1].EventType != "StockReserved" {
		t.Fatalf("the dead letter's payload is gone: %+v", evs)
	}

	t.Run("an envelope that disagrees with its row is a dead letter at once", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "invalid", 5, 1)
		if _, err := sale.Pool.Exec(t.Context(), copyStockEvent, "s1", "invalid", 3); err != nil {
			t.Fatal(err)
		}
		if _, err := sale.Pool.Exec(t.Context(), `
			INSERT INTO inventory.outbox_events
				(event_id, aggregate_type, aggregate_id, aggregate_version, event_type, routing_key, payload)
			SELECT gen_random_uuid(), aggregate_type, aggregate_id, 2, event_type, routing_key, payload
			FROM inventory.outbox_events
			WHERE aggregate_id = '{"store_id":"s1","product_id":"invalid"}' AND aggregate_version = 1`); err != nil {
			t.Fatal(err)
		}
		Eventually(t, 10*time.Second, func() bool {
			r := StockOutboxRow(t, sale.Pool, "s1", "invalid", 2)
			return r.Status == "DEAD_LETTER" && r.Attempts == 1 && r.LastError != ""
		})
	})

	t.Run("cleanup deletes only rows published over 24 hours ago", func(t *testing.T) {
		if _, err := sale.Pool.Exec(t.Context(), `
			INSERT INTO inventory.outbox_events (event_id, aggregate_type, aggregate_id, aggregate_version, event_type,
				routing_key, payload, status, created_at, published_at)
			SELECT gen_random_uuid(), 'old', '"published"', n, 'Old', 'old', '{}', 'PUBLISHED', now() - interval '3 days',
				now() - CASE WHEN n <= 2500 THEN interval '25 hours' ELSE interval '23 hours' END
			FROM generate_series(1, 2501) n`); err != nil {
			t.Fatal(err)
		}
		// The dead letter and the versions it blocks are old too, but unpublished.
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.outbox_events SET created_at = now() - interval '3 days'
			WHERE aggregate_id = '{"store_id":"s1","product_id":"milk"}'`); err != nil {
			t.Fatal(err)
		}
		Eventually(t, 10*time.Second, func() bool {
			var old, recent int
			if err := sale.Pool.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE aggregate_version <= 2500),
				count(*) FILTER (WHERE aggregate_version = 2501) FROM inventory.outbox_events
				WHERE aggregate_type = 'old'`).Scan(&old, &recent); err != nil {
				t.Fatal(err)
			}
			if recent != 1 {
				t.Fatal("deleted a row published 23 hours ago")
			}
			return old == 0
		})
		if evs := StockEvents(t, sale.Pool, "s1", "milk"); len(evs) != 4 {
			t.Fatalf("cleanup deleted unpublished rows, %d of 4 left", len(evs))
		}
	})

	t.Run("later versions wait until the dead letter is repaired", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "sentinel", 5, 1)
		all := ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "sentinel", 1))
		// The broker keeps a refused event in the stream, once per attempt.
		if v := slices.Compact(versions(OfStock(all, "s1", "milk"))); !slices.Equal(v, []int64{1, 2}) {
			t.Fatalf("a later version overtook the dead letter: %v", v)
		}
		if v := versions(OfStock(all, "s1", "invalid")); !slices.Equal(v, []int64{1}) {
			t.Fatalf("published behind an invalid event: %v", v)
		}
		WithBroker(t, s, func(ch *amqp.Channel) error {
			_, err := ch.QueueDelete("refuse", false, false, false)
			return err
		})
		tag, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.outbox_events
			SET status = 'PENDING', attempt_count = 0, next_retry_at = now()
			WHERE status = 'DEAD_LETTER' AND aggregate_id = '{"store_id":"s1","product_id":"milk"}'`)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal(fmt.Sprint(tag, err))
		}
		got := OfStock(ReadStream(t, s, inventoryStream, 10*time.Second, StockVersion("s1", "milk", 4)), "s1", "milk")
		if v := slices.Compact(versions(got)); !slices.Equal(v, []int64{1, 2, 3, 4}) {
			t.Fatalf("unexpected versions %v", v)
		}
	})
}
