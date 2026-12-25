package integration

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// checkoutIDs is what recovery must preserve. Fields not reached yet are empty.
type checkoutIDs struct {
	Order, Attempt, Payment string
	Deadline                time.Time
}

func readCheckoutIDs(t *testing.T, cs *CheckoutStack, reservation string) (ids checkoutIDs) {
	t.Helper()
	if err := cs.Pool.QueryRow(t.Context(), `
		SELECT o.id::text, o.current_attempt_id::text, COALESCE(m.payment_id, ''),
		       COALESCE(r.payment_deadline, 'epoch')
		FROM checkout.orders o
		JOIN inventory.reservations r ON r.id = o.reservation_id
		LEFT JOIN checkout.mock_payments m ON m.payment_attempt_id = o.current_attempt_id
		WHERE o.reservation_id = $1`, reservation,
	).Scan(&ids.Order, &ids.Attempt, &ids.Payment, &ids.Deadline); err != nil {
		t.Fatal(err)
	}
	return ids
}

func sagaStep(t *testing.T, cs *CheckoutStack, reservation string) (step string) {
	t.Helper()
	if err := cs.Pool.QueryRow(t.Context(), `SELECT s.current_step FROM checkout.sagas s
		JOIN checkout.orders o ON o.current_attempt_id = s.payment_attempt_id
		WHERE o.reservation_id = $1`, reservation).Scan(&step); err != nil {
		t.Fatal(err)
	}
	return step
}

// holdLock runs a locking statement in its own transaction. release is safe to
// call twice.
func holdLock(t *testing.T, cs *CheckoutStack, sql string, args ...any) (release func()) {
	t.Helper()
	return lockInTx(t, cs.Pool, sql, args...)
}

// lockInTx takes a lock and keeps it until release.
func lockInTx(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) (release func()) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release = func() { tx.Rollback(context.Background()) }
	t.Cleanup(release)
	if _, err := tx.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
	return release
}

// refuseCaptures makes every attempt to save a captured payment fail.
func refuseCaptures(t *testing.T, cs *CheckoutStack) (allow func()) {
	t.Helper()
	if _, err := cs.Pool.Exec(t.Context(), `ALTER TABLE checkout.payment_attempts
		ADD CONSTRAINT refuse_captures CHECK (payment_status <> 'SUCCEEDED') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if _, err := cs.Pool.Exec(t.Context(), `ALTER TABLE checkout.payment_attempts DROP CONSTRAINT refuse_captures`); err != nil {
			t.Fatal(err)
		}
	}
}

const (
	lockPayments = `LOCK TABLE checkout.mock_payments IN SHARE MODE`
	lockOrder    = `SELECT 1 FROM checkout.orders WHERE reservation_id = $1 FOR UPDATE`
)

// Checkout is killed at every point between a commit and the next call, on
// either side of it. The customer never retries.
func TestCheckoutCrashRecovery(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1, "MOCK_PAYMENT_PROFILE=missing",
		"MOCK_PAYMENT_MIN_DELAY=10ms", "MOCK_PAYMENT_MAX_DELAY=10ms",
		"SAGA_LEASE_DURATION=1s", "SAGA_SCAN_INTERVAL=100ms",
		"PAYMENT_RECONCILE_AFTER=200ms", "PAYMENT_RECONCILE_INTERVAL=200ms")
	gw := cs.Gateways[0].URL

	// atCommand reaches a crash point inside an Inventory command: before it
	// arrives there or, if committed, after Inventory has carried it out.
	atCommand := func(action string, committed bool) func(*testing.T, string, func()) func() {
		return func(t *testing.T, _ string, checkout func()) func() {
			reached, dead := make(chan struct{}), make(chan struct{})
			link.Intercept(func(c Command) *httptest.ResponseRecorder {
				if c.Action != action {
					return c.Forward()
				}
				if committed {
					if res := c.Forward(); res.Code != 200 {
						t.Errorf("%s: %d %s", action, res.Code, res.Body)
					}
				}
				close(reached)
				c.Hold(dead)
				return nil
			})
			checkout()
			select {
			case <-reached:
			case <-time.After(10 * time.Second):
				t.Fatalf("Checkout never sent %s", action)
			}
			return func() {
				link.Intercept(nil)
				close(dead)
			}
		}
	}

	for _, tc := range []struct {
		name, product, step string
		// reach starts the checkout, stops it at the crash point and returns
		// how to clear the way once Checkout is dead.
		reach func(t *testing.T, reservation string, checkout func()) (clear func())
	}{
		{"order saved, bind not sent", "c1", "ORDER_CREATED", atCommand("bind", false)},
		{"Inventory bound, bind not saved", "c2", "ORDER_CREATED", atCommand("bind", true)},
		{"bind saved, payment not created", "c3", "INVENTORY_LOCKED",
			func(t *testing.T, _ string, checkout func()) func() {
				release := holdLock(t, cs, lockPayments)
				checkout()
				waitForBlocked(t, cs.Pool, "InsertMockPayment", 1)
				return release
			}},
		{"payment created, not saved", "c4", "INVENTORY_LOCKED",
			func(t *testing.T, reservation string, checkout func()) func() {
				payments := holdLock(t, cs, lockPayments)
				checkout()
				waitForBlocked(t, cs.Pool, "InsertMockPayment", 1)
				order := holdLock(t, cs, lockOrder, reservation)
				payments()
				waitForBlocked(t, cs.Pool, "LockOrderByID", 1)
				if readCheckoutIDs(t, cs, reservation).Payment == "" {
					t.Fatal("payment was not created")
				}
				return order
			}},
		{"provider answered, outcome not saved", "c5", "PAYMENT_INITIATED",
			func(t *testing.T, _ string, checkout func()) func() {
				allow := refuseCaptures(t, cs)
				checkout()
				Eventually(t, 5*time.Second, func() bool {
					return bytes.Contains(cs.Checkouts[0].Logs(t), []byte("saga recovery did not finish"))
				})
				return allow
			}},
		{"capture saved, confirmation not sent", "c6", "PAYMENT_SUCCEEDED", atCommand("confirm", false)},
		{"Inventory sold, sale not saved", "c7", "PAYMENT_SUCCEEDED", atCommand("confirm", true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := EvalSetup(t, gw, "s1", tc.product, 5, 1)[0]
			r := Reserve(t, gw, u.Token, "", reserveBody("s1", tc.product, 2), 200, "")
			answered := make(chan struct{})
			clear := tc.reach(t, r.ReservationID, func() {
				go func() {
					defer close(answered)
					TryCheckout(context.Background(), gw, u.Token, "key-"+tc.product, checkoutBody(r.ReservationID))
				}()
			})
			cs.Checkouts[0].Kill(t)
			if step := sagaStep(t, cs, r.ReservationID); step != tc.step {
				t.Fatalf("crashed at %s, want %s", step, tc.step)
			}
			before := readCheckoutIDs(t, cs, r.ReservationID)
			clear()
			<-answered

			cs.Checkouts[0].Restart(t)
			cs.Gateways[0].Restart(t)
			expectConfirmed(t, cs, u, before.Order, tc.product)

			after := readCheckoutIDs(t, cs, r.ReservationID)
			if before.Deadline.Unix() == 0 {
				before.Deadline = after.Deadline
			}
			if before.Payment == "" {
				before.Payment = after.Payment
			}
			if after != before {
				t.Fatalf("recovery changed the checkout\nbefore %+v\nafter  %+v", before, after)
			}
			// The interrupted request can still be retried.
			if again := Checkout(t, gw, u.Token, "key-"+tc.product, checkoutBody(r.ReservationID), 200, ""); again.ID != before.Order || again.Order != "CONFIRMED" {
				t.Fatalf("retried key: %s", again.Body)
			}
		})
	}

	t.Run("a refused first bind leaves nothing behind", func(t *testing.T) {
		u := EvalSetup(t, gw, "s1", "refused", 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "refused", 2), 200, "")
		clear := atCommand("bind", false)(t, "", func() {
			go TryCheckout(context.Background(), gw, u.Token, "refused-key", checkoutBody(r.ReservationID))
		})
		cs.Checkouts[0].Kill(t)
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET expires_at = now() WHERE id = $1`, r.ReservationID); err != nil {
			t.Fatal(err)
		}
		clear()
		cs.Checkouts[0].Restart(t)
		cs.Gateways[0].Restart(t)
		Eventually(t, 8*time.Second, func() bool {
			var orders int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.orders WHERE reservation_id = $1`, r.ReservationID).Scan(&orders)
			return err == nil && orders == 0
		})
		assertNoCheckoutArtifacts(t, cs, r.ReservationID, u.ID, "refused-key")
		Checkout(t, gw, u.Token, "refused-key", checkoutBody(r.ReservationID), 409, "RESERVATION_EXPIRED")
	})
}

// A request loses its lease while Inventory is slow. It gets its answer while
// the new owner is still at the same step, so only the ownership token can
// keep its save out.
func TestSagaLeaseOwnership(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 2, "MOCK_PAYMENT_PROFILE=manual",
		"SAGA_LEASE_DURATION=1s", "SAGA_SCAN_INTERVAL=100ms", "PROXY_TIMEOUT=30s")
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "lease", 5, 1)[0]
	r := Reserve(t, gw, u.Token, "", reserveBody("s1", "lease", 2), 200, "")

	arrived := make(chan chan struct{}, 8)
	link.Intercept(func(c Command) *httptest.ResponseRecorder {
		res := c.Forward()
		reply := make(chan struct{})
		arrived <- reply
		c.Hold(reply)
		return res
	})
	defer link.Intercept(nil)
	next := func() chan struct{} {
		t.Helper()
		select {
		case reply := <-arrived:
			return reply
		case <-time.After(10 * time.Second):
			t.Fatal("no bind arrived")
			return nil
		}
	}
	lease := func() (owner string, expires time.Time) {
		t.Helper()
		if err := cs.Pool.QueryRow(t.Context(), `SELECT COALESCE(s.lease_owner::text, ''), COALESCE(s.lease_expires_at, 'epoch') FROM checkout.sagas s
			JOIN checkout.orders o ON o.id = s.order_id WHERE o.reservation_id = $1`, r.ReservationID).Scan(&owner, &expires); err != nil {
			t.Fatal(err)
		}
		return owner, expires
	}

	var stale CheckoutResult
	var staleErr error
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		stale, staleErr = TryCheckout(t.Context(), gw, u.Token, "lease-key", checkoutBody(r.ReservationID))
	}()
	first := next()
	firstOwner, _ := lease()
	second := next() // A worker claimed the expired lease and sent its own bind.
	owner, expires := lease()
	if owner == firstOwner {
		t.Fatal("ownership token was reused")
	}

	close(first)
	<-answered
	if staleErr != nil || stale.Status != 409 || stale.Code != "CHECKOUT_IN_PROGRESS" {
		t.Fatalf("request without a lease: %v %d %s", staleErr, stale.Status, stale.Body)
	}
	if step := sagaStep(t, cs, r.ReservationID); step != "ORDER_CREATED" {
		t.Fatalf("lost lease still saved %s", step)
	}
	// The working owner keeps its claim for as long as it needs.
	Eventually(t, 10*time.Second, func() bool {
		_, now := lease()
		return now.After(expires.Add(2 * time.Second))
	})
	if now, _ := lease(); now != owner || len(link.Seen("bind", r.ReservationID)) != 2 {
		t.Fatal("a renewed lease was taken")
	}
	close(second)
	Eventually(t, 10*time.Second, func() bool { return sagaStep(t, cs, r.ReservationID) == "PAYMENT_INITIATED" })
	done := Checkout(t, gw, u.Token, "lease-key", checkoutBody(r.ReservationID), 200, "")
	assertSingleCheckout(t, cs, done.ID)
}

// A payment retry is as recoverable as a first checkout, and learns of its
// outcome the same ways.
func TestRetryCrashRecovery(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1, "MOCK_PAYMENT_PROFILE=failure",
		"MOCK_PAYMENT_MIN_DELAY=10ms", "MOCK_PAYMENT_MAX_DELAY=10ms",
		"SAGA_LEASE_DURATION=1s", "SAGA_SCAN_INTERVAL=100ms",
		"PAYMENT_RECONCILE_AFTER=200ms", "PAYMENT_RECONCILE_INTERVAL=200ms")
	// No callback arrives: only queries tell.
	cs.Checkouts[0].Restart(t, "GATEWAY_URL=http://127.0.0.1:1")
	cs.Gateways[0].Restart(t)
	gw := cs.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "again", 5, 2)
	var orders, reservations [2]string
	for i, u := range users {
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", "again", 2), 200, "")
		reservations[i] = r.ReservationID
		orders[i] = Checkout(t, gw, u.Token, "first", checkoutBody(r.ReservationID), 200, "").ID
	}
	waitFor := func(i int, status string) {
		t.Helper()
		Eventually(t, 10*time.Second, func() bool {
			return GetOrder(t, gw, users[i].Token, orders[i], 200, "").OrderStatus == status
		})
	}
	waitFor(0, "PAYMENT_FAILED")
	waitFor(1, "PAYMENT_FAILED")

	cs.Checkouts[0].Restart(t, "MOCK_PAYMENT_PROFILE=missing")
	cs.Gateways[0].Restart(t)
	dead := make(chan struct{})
	reached := make(chan struct{}, 2)
	link.Intercept(func(c Command) *httptest.ResponseRecorder {
		reached <- struct{}{}
		c.Hold(dead)
		return nil
	})
	for i, u := range users {
		go TryCheckout(context.Background(), gw, u.Token, "second", checkoutBody(reservations[i]))
	}
	for range users {
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
			t.Fatal("retry never reached Inventory")
		}
	}
	cs.Checkouts[0].Kill(t)
	// The second Customer's time runs out before recovery.
	if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET expires_at = now() WHERE id = $1`, reservations[1]); err != nil {
		t.Fatal(err)
	}
	link.Intercept(nil)
	close(dead)
	cs.Checkouts[0].Restart(t)
	cs.Gateways[0].Restart(t)
	waitFor(0, "CONFIRMED")
	waitFor(1, "EXPIRED")

	for i, want := range []string{"OrderCreated PaymentFailed OrderConfirmed", "OrderCreated PaymentFailed OrderExpired"} {
		var got []string
		for _, e := range OrderEvents(t, cs.Pool, orders[i]) {
			got = append(got, e.EventType)
		}
		if strings.Join(got, " ") != want {
			t.Fatalf("order %d events %q, want %q", i, got, want)
		}
	}
	Eventually(t, 5*time.Second, func() bool {
		stock := CheckStock(t, cs.Pool, "s1", "again", 5)
		return stock.Sold == 2 && stock.Available == 3
	})
}
