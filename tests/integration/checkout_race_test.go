package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCheckoutRaces(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	// These races are between requests. TestCheckoutCrashRecovery covers the
	// worker, which would otherwise claim the sagas rewound below.
	cs := StartCheckout(t, s, 2, "MOCK_PAYMENT_PROFILE=manual", "SAGA_SCAN_INTERVAL=1h")
	gw0 := cs.Gateways[0].URL
	gw1 := cs.Gateways[1].URL
	gateway := func(i int) string { return cs.Gateways[i%2].URL }

	waitForLock := func(t *testing.T, queryLike string, n int) {
		t.Helper()
		Eventually(t, 5*time.Second, func() bool {
			var got int
			err := cs.Pool.QueryRow(t.Context(), `
				SELECT count(*) FROM pg_stat_activity
				WHERE wait_event_type = 'Lock'
				  AND query LIKE $1
				  AND pid <> pg_backend_pid()`, queryLike).Scan(&got)
			return err == nil && got == n
		})
	}

	t.Run("provisional state commits before Inventory is called and no tx stays open", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "before-inv", 5, 1)
		res := Reserve(t, gw0, users[0].Token, "", reserveBody("s1", "before-inv", 2), 200, "")

		// Hold a row lock on the reservation so Inventory's bind blocks deterministically.
		lockTx, err := cs.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer lockTx.Rollback(context.Background())
		if _, err := lockTx.Exec(t.Context(), `SELECT 1 FROM inventory.reservations WHERE id = $1 FOR UPDATE`, res.ReservationID); err != nil {
			t.Fatal(err)
		}

		var first CheckoutResult
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			first, firstErr = TryCheckout(t.Context(), gw0, users[0].Token, "in-flight-key", checkoutBody(res.ReservationID))
		}()

		// Wait until Inventory is actually blocked trying to lock the reservation.
		waitForLock(t, "%name: LockReservationByID%", 1)

		// While Inventory is blocked, Checkout's provisional key, order, attempt, and saga
		// must ALREADY be committed and visible from another connection.
		var orderStatus, attemptStatus, sagaStep, keyStatus string
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT o.status, a.payment_status, s.current_step, k.status
			FROM checkout.orders o
			JOIN checkout.payment_attempts a ON a.order_id = o.id
			JOIN checkout.sagas s ON s.payment_attempt_id = a.id
			JOIN checkout.idempotency_keys k ON k.order_id = o.id
			WHERE o.reservation_id = $1`, res.ReservationID,
		).Scan(&orderStatus, &attemptStatus, &sagaStep, &keyStatus); err != nil {
			t.Fatalf("provisional checkout state not committed before Inventory call: %v", err)
		}
		if orderStatus != "PROCESSING" || attemptStatus != "CREATED" || sagaStep != "ORDER_CREATED" || keyStatus != "PROCESSING" {
			t.Fatalf("unexpected provisional state: order=%s attempt=%s saga=%s key=%s", orderStatus, attemptStatus, sagaStep, keyStatus)
		}

		// No Checkout transaction may remain open (idle in transaction) across the remote call.
		var openCheckoutTxs int
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE state = 'idle in transaction'
			  AND query LIKE '%checkout.%'
			  AND pid <> pg_backend_pid()`).Scan(&openCheckoutTxs); err != nil {
			t.Fatal(err)
		}
		if openCheckoutTxs != 0 {
			t.Fatalf("found %d open Checkout transactions during remote Inventory call", openCheckoutTxs)
		}

		// Same key arriving at replica 1 while initiation is PROCESSING gets 409 CHECKOUT_IN_PROGRESS + Retry-After: 1.
		inProg := Checkout(t, gw1, users[0].Token, "in-flight-key", checkoutBody(res.ReservationID), 409, "CHECKOUT_IN_PROGRESS")
		if inProg.Header.Get("Retry-After") != "1" {
			t.Fatalf("want Retry-After: 1, got %q", inProg.Header.Get("Retry-After"))
		}

		// Different key from the same owner arriving at replica 1 while initiation is PROCESSING also gets 409 CHECKOUT_IN_PROGRESS.
		otherKey := Checkout(t, gw1, users[0].Token, "other-in-flight-key", checkoutBody(res.ReservationID), 409, "CHECKOUT_IN_PROGRESS")
		if otherKey.Header.Get("Retry-After") != "1" {
			t.Fatalf("want Retry-After: 1, got %q", otherKey.Header.Get("Retry-After"))
		}

		// Release the Inventory lock; the original request completes to PENDING.
		if err := lockTx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-done
		if firstErr != nil || first.Status != 200 || first.Order != "PENDING" {
			t.Fatalf("original checkout failed after lock release: err=%v status=%d body=%s", firstErr, first.Status, first.Body)
		}

		// Retrying both keys now returns the completed PENDING order without a second attempt.
		if r := Checkout(t, gw1, users[0].Token, "in-flight-key", checkoutBody(res.ReservationID), 200, ""); r.ID != first.ID || r.Order != "PENDING" {
			t.Fatalf("same key retry: want %s, got %s", first.Body, r.Body)
		}
		if r := Checkout(t, gw1, users[0].Token, "other-in-flight-key", checkoutBody(res.ReservationID), 200, ""); r.ID != first.ID || r.Order != "PENDING" {
			t.Fatalf("other key retry: want %s, got %s", first.Body, r.Body)
		}
		assertSingleCheckout(t, cs, first.ID)
	})

	t.Run("definitive first-bind rejections clean up provisional state completely", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "reject-co", 10, 2)
		owner, foreign := users[0], users[1]

		// 1. Unknown reservation -> 404
		unknownRes := uuid.NewString()
		Checkout(t, gw0, owner.Token, "reject-unknown", checkoutBody(unknownRes), 404, "RESERVATION_NOT_FOUND")
		assertNoCheckoutArtifacts(t, cs, unknownRes, owner.ID, "reject-unknown")

		// 2. Foreign customer's reservation -> 404 (and does not block owner afterwards)
		ownedRes := Reserve(t, gw0, owner.Token, "", reserveBody("s1", "reject-co", 1), 200, "")
		Checkout(t, gw0, foreign.Token, "reject-foreign", checkoutBody(ownedRes.ReservationID), 404, "RESERVATION_NOT_FOUND")
		assertNoCheckoutArtifacts(t, cs, ownedRes.ReservationID, foreign.ID, "reject-foreign")

		// 3. Overdue ACTIVE reservation (before sweeper runs) -> 409 RESERVATION_EXPIRED
		overdueRes := Reserve(t, gw0, foreign.Token, "", reserveBody("s1", "reject-co", 1), 200, "")
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, overdueRes.ReservationID); err != nil {
			t.Fatal(err)
		}
		Checkout(t, gw0, foreign.Token, "reject-overdue", checkoutBody(overdueRes.ReservationID), 409, "RESERVATION_EXPIRED")
		assertNoCheckoutArtifacts(t, cs, overdueRes.ReservationID, foreign.ID, "reject-overdue")
		// Hold must remain un-revived (still ACTIVE overdue, never PAYMENT_PENDING).
		var overdueStatus string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT status FROM inventory.reservations WHERE id = $1`, overdueRes.ReservationID).Scan(&overdueStatus); err != nil {
			t.Fatal(err)
		}
		if overdueStatus != "ACTIVE" {
			t.Fatalf("overdue hold changed status to %s", overdueStatus)
		}

		// 4. Explicitly EXPIRED reservation -> 409 RESERVATION_EXPIRED
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET status = 'EXPIRED' WHERE id = $1`, overdueRes.ReservationID); err != nil {
			t.Fatal(err)
		}
		Checkout(t, gw0, foreign.Token, "reject-expired", checkoutBody(overdueRes.ReservationID), 409, "RESERVATION_EXPIRED")
		assertNoCheckoutArtifacts(t, cs, overdueRes.ReservationID, foreign.ID, "reject-expired")

		// 5. RELEASED reservation -> 409 RESERVATION_RELEASED
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET status = 'RELEASED' WHERE id = $1`, overdueRes.ReservationID); err != nil {
			t.Fatal(err)
		}
		Checkout(t, gw0, foreign.Token, "reject-released", checkoutBody(overdueRes.ReservationID), 409, "RESERVATION_RELEASED")
		assertNoCheckoutArtifacts(t, cs, overdueRes.ReservationID, foreign.ID, "reject-released")

		// Rejected key is free to be reused for a valid reservation.
		co := Checkout(t, gw0, owner.Token, "reject-unknown", checkoutBody(ownedRes.ReservationID), 200, "")
		if co.Order != "PENDING" {
			t.Fatalf("reusing cleaned-up key failed: %s", co.Body)
		}
	})

	t.Run("foreign Customer racing the owner gets 404 and cannot permanently block the owner", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "foreign-race", 5, 2)
		owner, foreign := users[0], users[1]
		res := Reserve(t, gw0, owner.Token, "", reserveBody("s1", "foreign-race", 1), 200, "")

		// Hold lock on the reservation row so the foreign customer's bind blocks in Inventory.
		lockTx, err := cs.Pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer lockTx.Rollback(context.Background())
		if _, err := lockTx.Exec(t.Context(), `SELECT 1 FROM inventory.reservations WHERE id = $1 FOR UPDATE`, res.ReservationID); err != nil {
			t.Fatal(err)
		}

		var foreignRes CheckoutResult
		var foreignErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			foreignRes, foreignErr = TryCheckout(t.Context(), gw0, foreign.Token, "foreign-race-key", checkoutBody(res.ReservationID))
		}()

		// Wait until the foreign customer's provisional order is committed and Inventory bind is blocked.
		waitForLock(t, "%name: LockReservationByID%", 1)

		// While the foreign customer's provisional order is briefly in the way, the owner gets CHECKOUT_IN_PROGRESS.
		blocked := Checkout(t, gw1, owner.Token, "owner-race-key", checkoutBody(res.ReservationID), 409, "CHECKOUT_IN_PROGRESS")
		if blocked.Header.Get("Retry-After") != "1" {
			t.Fatalf("want Retry-After: 1, got %q", blocked.Header.Get("Retry-After"))
		}

		// Release the lock: foreign customer gets 404 and cleans up its provisional order.
		if err := lockTx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-done
		if foreignErr != nil || foreignRes.Status != 404 || foreignRes.Code != "RESERVATION_NOT_FOUND" {
			t.Fatalf("foreign customer: want 404 RESERVATION_NOT_FOUND, got err=%v status=%d body=%s", foreignErr, foreignRes.Status, foreignRes.Body)
		}
		assertNoCheckoutArtifacts(t, cs, res.ReservationID, foreign.ID, "foreign-race-key")

		// Owner now succeeds cleanly.
		co := Checkout(t, gw1, owner.Token, "owner-race-key", checkoutBody(res.ReservationID), 200, "")
		if co.Order != "PENDING" {
			t.Fatalf("owner retry failed: %s", co.Body)
		}
		assertSingleCheckout(t, cs, co.ID)

		// Another attempt by the foreign customer after the owner's order exists gets 404 directly.
		Checkout(t, gw0, foreign.Token, "foreign-after-key", checkoutBody(res.ReservationID), 404, "RESERVATION_NOT_FOUND")
	})

	t.Run("different keys racing across replicas create one order and one live attempt", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "multi-key-race", 5, 1)
		res := Reserve(t, gw0, users[0].Token, "", reserveBody("s1", "multi-key-race", 2), 200, "")

		const n = 20
		results := make([]CheckoutResult, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				r, err := TryCheckout(t.Context(), gateway(i), users[0].Token, fmt.Sprintf("race-key-%d", i), checkoutBody(res.ReservationID))
				if err != nil {
					t.Errorf("key %d: %v", i, err)
					return
				}
				results[i] = r
			})
		}
		wg.Wait()

		orderIDs := map[string]bool{}
		for i, r := range results {
			switch {
			case r.Status == 200 && r.Order == "PENDING":
				orderIDs[r.ID] = true
			case r.Status == 409 && r.Code == "CHECKOUT_IN_PROGRESS" && r.Header.Get("Retry-After") == "1":
			default:
				t.Fatalf("key %d unexpected response: %d %s (Retry-After=%q)", i, r.Status, r.Body, r.Header.Get("Retry-After"))
			}
		}
		if len(orderIDs) != 1 {
			t.Fatalf("want exactly 1 order ID, got %v", orderIDs)
		}
		for id := range orderIDs {
			assertSingleCheckout(t, cs, id)
		}
	})

	t.Run("transient Inventory outage and mid-saga crash recover cleanly with same attempt and payment", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "outage-co", 10, 2)
		res1 := Reserve(t, gw0, users[0].Token, "", reserveBody("s1", "outage-co", 2), 200, "")
		res2 := Reserve(t, gw0, users[1].Token, "", reserveBody("s1", "outage-co", 3), 200, "")

		// 1. Stop Inventory; checkout saves provisional rows (Tx 1) and returns 503.
		cs.Inventory.Stop(t)
		Checkout(t, gw0, users[0].Token, "outage-key", checkoutBody(res1.ReservationID), 503, "SERVICE_UNAVAILABLE")

		var orderID, attemptID string
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT o.id::text, o.current_attempt_id::text
			FROM checkout.orders o WHERE o.reservation_id = $1`, res1.ReservationID,
		).Scan(&orderID, &attemptID); err != nil {
			t.Fatalf("provisional order lost after transient error: %v", err)
		}

		// Restart Inventory, pre-bind the reservation as if the previous bind committed right before network drop.
		cs.Inventory.Restart(t)
		cs.Gateways[0].Restart(t)
		cs.Gateways[1].Restart(t)
		origDeadline := callInventoryBind(t, cs.Inventory.URL, res1.ReservationID, users[0].ID, orderID, attemptID, http.StatusOK)

		// Retry with the same key: replays Inventory bind without extending deadline, creates 1 payment & 1 OrderCreated.
		co1 := Checkout(t, gw1, users[0].Token, "outage-key", checkoutBody(res1.ReservationID), 200, "")
		if co1.ID != orderID || co1.Order != "PENDING" {
			t.Fatalf("recovery created different order: want %s, got %s", orderID, co1.Body)
		}
		var afterDeadline time.Time
		if err := cs.Pool.QueryRow(t.Context(), `SELECT payment_deadline FROM inventory.reservations WHERE id = $1`, res1.ReservationID).Scan(&afterDeadline); err != nil {
			t.Fatal(err)
		}
		if !afterDeadline.UTC().Equal(origDeadline) {
			t.Fatalf("replayed bind extended deadline from %s to %s", origDeadline, afterDeadline.UTC())
		}
		assertSingleCheckout(t, cs, orderID)

		// 2. Crash after mock payment was persisted, before Tx 3 committed:
		// First do a normal checkout to get valid rows, then roll order/attempt/saga/key back to INVENTORY_LOCKED
		// with an expired lease while keeping the durable mock_payments row intact!
		co2 := Checkout(t, gw0, users[1].Token, "crash-after-pay", checkoutBody(res2.ReservationID), 200, "")
		var attempt2, origPaymentID string
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT id::text, provider_payment_id FROM checkout.payment_attempts WHERE order_id = $1`, co2.ID,
		).Scan(&attempt2, &origPaymentID); err != nil {
			t.Fatal(err)
		}
		for _, stmt := range []struct {
			sql  string
			args []any
		}{
			{`UPDATE checkout.orders SET status = 'PROCESSING' WHERE id = $1`, []any{co2.ID}},
			{`UPDATE checkout.payment_attempts SET payment_status = 'CREATED', provider_payment_id = NULL WHERE id = $1`, []any{attempt2}},
			{`UPDATE checkout.sagas SET current_step = 'INVENTORY_LOCKED', lease_owner = gen_random_uuid(), lease_expires_at = now() - interval '1 second' WHERE payment_attempt_id = $1`, []any{attempt2}},
			{`UPDATE checkout.idempotency_keys SET status = 'PROCESSING' WHERE payment_attempt_id = $1`, []any{attempt2}},
		} {
			if _, err := cs.Pool.Exec(t.Context(), stmt.sql, stmt.args...); err != nil {
				t.Fatal(err)
			}
		}

		// Retry with the same key: resumes from INVENTORY_LOCKED, mock provider returns the SAME payment_id, no second OrderCreated!
		resumed := Checkout(t, gw1, users[1].Token, "crash-after-pay", checkoutBody(res2.ReservationID), 200, "")
		if resumed.ID != co2.ID || resumed.Order != "PENDING" {
			t.Fatalf("resume after mock payment failed: %s", resumed.Body)
		}
		var resumedPaymentID string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT provider_payment_id FROM checkout.payment_attempts WHERE id = $1`, attempt2).Scan(&resumedPaymentID); err != nil {
			t.Fatal(err)
		}
		if resumedPaymentID != origPaymentID {
			t.Fatalf("mock provider created a second payment: want %s, got %s", origPaymentID, resumedPaymentID)
		}
		assertSingleCheckout(t, cs, co2.ID)
	})

	t.Run("the database enforces one order per reservation and one live attempt per order", func(t *testing.T) {
		users := EvalSetup(t, gw0, "s1", "db-guards", 5, 1)
		res := Reserve(t, gw0, users[0].Token, "", reserveBody("s1", "db-guards", 1), 200, "")
		co := Checkout(t, gw0, users[0].Token, "guard-key", checkoutBody(res.ReservationID), 200, "")

		var attemptID string
		if err := cs.Pool.QueryRow(t.Context(), `SELECT current_attempt_id::text FROM checkout.orders WHERE id = $1`, co.ID).Scan(&attemptID); err != nil {
			t.Fatal(err)
		}

		for name, sql := range map[string]string{
			"duplicate order for reservation": fmt.Sprintf(
				`INSERT INTO checkout.orders (id, user_id, reservation_id, status) VALUES (gen_random_uuid(), '%s', '%s', 'PROCESSING')`,
				users[0].ID, res.ReservationID),
			"second CREATED attempt": fmt.Sprintf(
				`INSERT INTO checkout.payment_attempts (id, order_id, attempt_number, reservation_id, payment_status, refund_status)
				 VALUES (gen_random_uuid(), '%s', 2, '%s', 'CREATED', 'NONE')`, co.ID, res.ReservationID),
			"second PENDING attempt": fmt.Sprintf(
				`INSERT INTO checkout.payment_attempts (id, order_id, attempt_number, reservation_id, payment_status, refund_status)
				 VALUES (gen_random_uuid(), '%s', 2, '%s', 'PENDING', 'NONE')`, co.ID, res.ReservationID),
			"second mock payment for attempt": fmt.Sprintf(
				`INSERT INTO checkout.mock_payments (payment_id, payment_attempt_id, order_id, amount, currency, scenario, status)
				 VALUES ('pay_dup', '%s', '%s', 10000, 'INR', 'mixed', 'PENDING')`, attemptID, co.ID),
		} {
			_, err := cs.Pool.Exec(t.Context(), sql)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
				t.Errorf("%s: want SQLSTATE 23505, got %v", name, err)
			}
		}
	})
}

func assertSingleCheckout(t *testing.T, cs *CheckoutStack, orderID string) {
	t.Helper()
	var attempts, sagas, payments int
	if err := cs.Pool.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM checkout.payment_attempts WHERE order_id = $1),
		       (SELECT count(*) FROM checkout.sagas WHERE order_id = $1),
		       (SELECT count(*) FROM checkout.mock_payments WHERE order_id = $1)`, orderID,
	).Scan(&attempts, &sagas, &payments); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || sagas != 1 || payments != 1 {
		t.Fatalf("order %s: want 1 attempt/saga/payment, got %d/%d/%d", orderID, attempts, sagas, payments)
	}
	if evs := OrderEvents(t, cs.Pool, orderID); len(evs) != 1 || evs[0].EventType != "OrderCreated" {
		t.Fatalf("order %s: want 1 OrderCreated event, got %d", orderID, len(evs))
	}
}

func assertNoCheckoutArtifacts(t *testing.T, cs *CheckoutStack, resID, userID, key string) {
	t.Helper()
	var orders, attempts, sagas, keys, payments, outbox int
	if err := cs.Pool.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM checkout.orders WHERE reservation_id = $1),
		       (SELECT count(*) FROM checkout.payment_attempts WHERE reservation_id = $1),
		       (SELECT count(*) FROM checkout.sagas s JOIN checkout.orders o ON o.id = s.order_id WHERE o.reservation_id = $1),
		       (SELECT count(*) FROM checkout.idempotency_keys WHERE user_id = $2 AND idempotency_key = $3),
		       (SELECT count(*) FROM checkout.mock_payments m JOIN checkout.orders o ON o.id = m.order_id WHERE o.reservation_id = $1),
		       (SELECT count(*) FROM checkout.outbox_events e JOIN checkout.orders o ON to_jsonb(o.id::text) = e.aggregate_id WHERE o.reservation_id = $1)`,
		resID, userID, key,
	).Scan(&orders, &attempts, &sagas, &keys, &payments, &outbox); err != nil {
		t.Fatal(err)
	}
	if orders != 0 || attempts != 0 || sagas != 0 || keys != 0 || payments != 0 || outbox != 0 {
		t.Fatalf("leftover checkout state after rejected bind: orders=%d attempts=%d sagas=%d keys=%d payments=%d outbox=%d",
			orders, attempts, sagas, keys, payments, outbox)
	}
}
