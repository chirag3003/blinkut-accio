package integration

import (
	"testing"
	"time"
)

// TestOutboxAgeGauges checks what an operator sees of Catalog's and Checkout's
// outboxes while RabbitMQ is down and after it returns.
func TestOutboxAgeGauges(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	receiver := NewReceiver(t)
	env := append(receiver.Env(), "OUTBOX_AGE_INTERVAL=200ms")
	cs := StartCheckout(t, s, 1, append(env, "MOCK_PAYMENT_PROFILE=manual")...)
	cs.Catalog.Restart(t, env...)
	gw := cs.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 5, 1)

	// age is -1 until the service has reported one.
	age := func(service string) float64 {
		for _, p := range receiver.Points(service + ".outbox.oldest_unpublished_age") {
			if p.Service == service {
				return p.Value
			}
		}
		return -1
	}
	services := []string{"catalog", "checkout"}
	all := func(within time.Duration, want func(float64) bool) {
		t.Helper()
		for _, service := range services {
			Eventually(t, within, func() bool { return want(age(service)) })
		}
	}
	idle := func(v float64) bool { return v == 0 }
	all(15*time.Second, idle)

	// Not a kill: see TestRelayBrokerOutage.
	s.docker(t, "stop", "rabbitmq")
	reservation := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 1), 200, "").ReservationID
	Checkout(t, gw, users[0].Token, "outbox-age", checkoutBody(reservation), 200, "")
	mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "2500")
	all(10*time.Second, func(v float64) bool { return v >= 1 })
	all(10*time.Second, func(v float64) bool { return v >= 3 })

	s.RestartDependency(t, "rabbitmq")
	all(45*time.Second, idle)
}
