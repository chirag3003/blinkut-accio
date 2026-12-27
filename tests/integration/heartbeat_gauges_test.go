package integration

import (
	"testing"
	"time"
)

// TestOutboxGaugesAfterHeartbeatMoves moves heartbeat duty from one Inventory
// replica to the other while RabbitMQ is down. No replica may go on reporting
// the outage once it is over.
func TestOutboxGaugesAfterHeartbeatMoves(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	receiver := NewReceiver(t)
	sale := StartSale(t, s, 2)
	gw := sale.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 5, 1)

	// Only the replica named in test_duty can claim a beat.
	pgExec(t, sale.Pool, `CREATE TABLE public.test_duty AS SELECT 'replica-a' AS holder;
		CREATE FUNCTION public.test_duty() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			IF current_setting('application_name') = (SELECT holder FROM public.test_duty) THEN RETURN NEW; END IF;
			RETURN NULL;
		END $$;
		CREATE TRIGGER test_duty BEFORE UPDATE ON inventory.heartbeat FOR EACH ROW EXECUTE FUNCTION public.test_duty()`)
	for i, name := range []string{"replica-a", "replica-b"} {
		sale.Inventories[i].Restart(t, append(receiver.Env(), "DATABASE_URL="+s.DatabaseURL+"&application_name="+name,
			"OUTBOX_AGE_INTERVAL=200ms", "INVENTORY_HEARTBEAT_INTERVAL=200ms", "INVENTORY_HEARTBEAT_BLOCKED_AFTER=1s")...)
	}

	const age, blocked = "inventory.outbox.oldest_unpublished_age", "inventory.outbox.blocked_keys"
	over := func(metric string, limit float64) func() bool {
		return func() bool {
			value, _ := maxGauge(receiver, "inventory", metric)
			return value >= limit
		}
	}
	// Not a kill: see TestRelayBrokerOutage.
	s.docker(t, "stop", "rabbitmq")
	// The Gateway may still hold connections to the replaced replica.
	Eventually(t, 10*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, users[0].Token, "", reserveBody("s1", "milk", 1))
		return err == nil && res.Status == 200
	})
	Eventually(t, 15*time.Second, over(age, 2))
	Eventually(t, 15*time.Second, over(blocked, 1))

	pgExec(t, sale.Pool, `UPDATE public.test_duty SET holder = 'replica-b'`)
	var moved int64
	if err := sale.Pool.QueryRow(t.Context(), `SELECT version FROM inventory.heartbeat`).Scan(&moved); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 10*time.Second, func() bool {
		var version int64
		err := sale.Pool.QueryRow(t.Context(), `SELECT version FROM inventory.heartbeat`).Scan(&version)
		return err == nil && version > moved+2
	})

	s.RestartDependency(t, "rabbitmq")
	for _, metric := range []string{age, blocked} {
		Eventually(t, 45*time.Second, func() bool { return allGaugesEqual(receiver, "inventory", metric, 0, 2) })
	}
}
