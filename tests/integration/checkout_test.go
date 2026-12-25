package integration

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/events"

	"github.com/google/uuid"
)

func TestCheckout(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual")
	gw := cs.Gateways[0].URL

	t.Run("a Customer checks out a Reservation and polls the pending order", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "milk", 10, 1)
		res := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 3), 200, "")

		co := Checkout(t, gw, users[0].Token, "co-happy-1", checkoutBody(res.ReservationID), 200, "")
		if co.ID == "" || co.Order != "PENDING" {
			t.Fatalf("unexpected checkout response: %s", co.Body)
		}
		if co.Body != `{"id":"`+co.ID+`","status":"PENDING"}` {
			t.Fatalf("checkout response differs from contract: %s", co.Body)
		}

		// Inventory reservation moved to PAYMENT_PENDING with 10-minute deadline.
		var resStatus, boundOrder, boundAttempt string
		var deadline time.Time
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT status, order_id::text, payment_attempt_id::text, payment_deadline
			FROM inventory.reservations WHERE id = $1`, res.ReservationID,
		).Scan(&resStatus, &boundOrder, &boundAttempt, &deadline); err != nil {
			t.Fatal(err)
		}
		if resStatus != "PAYMENT_PENDING" || boundOrder != co.ID || boundAttempt == "" {
			t.Fatalf("unexpected reservation binding: status=%s order=%s attempt=%s", resStatus, boundOrder, boundAttempt)
		}
		if diff := time.Until(deadline); diff < 9*time.Minute || diff > 11*time.Minute {
			t.Fatalf("expected ~10m payment deadline, got %s from now", diff)
		}
		CheckStock(t, cs.Pool, "s1", "milk", 10)

		// Repeating Inventory bind for the same attempt never extends the deadline.
		againDeadline := callInventoryBind(t, cs.Inventory.URL, res.ReservationID, users[0].ID, co.ID, boundAttempt, http.StatusOK)
		if !againDeadline.Equal(deadline.UTC()) {
			t.Fatalf("repeated bind extended deadline from %s to %s", deadline.UTC(), againDeadline)
		}
		// Binding the same reservation to another attempt is rejected.
		callInventoryBind(t, cs.Inventory.URL, res.ReservationID, users[0].ID, co.ID, uuid.NewString(), http.StatusConflict)

		// Mock provider persisted exactly one payment linked to the attempt.
		var providerPayID, mockPayID, mockStatus string
		var mockAmount int64
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT a.provider_payment_id, m.payment_id, m.status, m.amount
			FROM checkout.payment_attempts a
			JOIN checkout.mock_payments m ON m.payment_attempt_id = a.id
			WHERE a.id = $1`, boundAttempt,
		).Scan(&providerPayID, &mockPayID, &mockStatus, &mockAmount); err != nil {
			t.Fatal(err)
		}
		if providerPayID == "" || providerPayID != mockPayID || mockStatus != "PENDING" || mockAmount != 30000 {
			t.Fatalf("unexpected payment linkage: attempt=%q mock=%q status=%s amount=%d", providerPayID, mockPayID, mockStatus, mockAmount)
		}

		// Poll order via Gateway.
		ord := GetOrder(t, gw, users[0].Token, co.ID, 200, "")
		if ord.ID != co.ID || ord.OrderStatus != "PENDING" || ord.ReservationID != res.ReservationID ||
			ord.StoreID == nil || *ord.StoreID != "s1" ||
			ord.ProductID == nil || *ord.ProductID != "milk" ||
			ord.Qty == nil || *ord.Qty != 3 ||
			ord.UnitPrice == nil || *ord.UnitPrice != 10000 ||
			ord.Amount == nil || *ord.Amount != 30000 ||
			ord.Currency != "INR" ||
			ord.PaymentStatus != "PENDING" || ord.RefundStatus != "NONE" ||
			ord.CreatedAt == "" || ord.ConfirmedAt != nil {
			t.Fatalf("unexpected polled order: %s", ord.Body)
		}

		// OrderCreated outbox event written once and schema-valid.
		evs := OrderEvents(t, cs.Pool, co.ID)
		if len(evs) != 1 || evs[0].EventType != "OrderCreated" || evs[0].AggregateVersion != 1 ||
			evs[0].CorrelationID != co.Header.Get("X-Correlation-ID") {
			t.Fatalf("unexpected order events: %+v", evs)
		}
		var data events.OrderEventData
		if err := json.Unmarshal(evs[0].Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.OrderID.String() != co.ID || data.UserID.String() != users[0].ID ||
			data.ReservationID.String() != res.ReservationID || data.StoreID != "s1" ||
			data.ProductID != "milk" || data.Qty != 3 || data.UnitPrice != 10000 ||
			data.Amount != 30000 || data.Currency != "INR" || data.ProductName == "" {
			t.Fatalf("unexpected OrderCreated data: %s", evs[0].Data)
		}
	})

	t.Run("invalid requests and credentials are refused without starting a saga", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "valid-co", 5, 1)
		res := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "valid-co", 1), 200, "")

		// Missing, empty, whitespace, too-long, or NUL Idempotency-Key.
		for _, badKey := range []string{"", "   ", strings.Repeat("k", 256)} {
			Checkout(t, gw, users[0].Token, badKey, checkoutBody(res.ReservationID), 400, "INVALID_REQUEST")
		}
		// Malformed or invalid JSON bodies.
		for _, badBody := range []string{
			`{`, `null`, `{}`,
			`{"reservation_id":""}`,
			`{"reservation_id":"not-a-uuid"}`,
			`{"reservation_id":null}`,
			`{"reservation_id":"` + res.ReservationID + `","amount":100}`,
		} {
			Checkout(t, gw, users[0].Token, "bad-body-key", badBody, 400, "INVALID_REQUEST")
		}
		// Unauthenticated checkout and polling.
		Checkout(t, gw, "", "unauth-key", checkoutBody(res.ReservationID), 401, "UNAUTHORIZED")
		GetOrder(t, gw, "", uuid.NewString(), 401, "UNAUTHORIZED")

		// Internal bind endpoint enforces caller authentication and allowlist.
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, cs.Inventory.URL+"/internal/reservations/"+res.ReservationID+"/bind", strings.NewReader(`{}`))
		resp, err := checkoutClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("bind without internal secret: want 401, got %d", resp.StatusCode)
		}
		req2, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, cs.Inventory.URL+"/internal/reservations/"+res.ReservationID+"/bind", strings.NewReader(`{}`))
		auth.SetInternalHeaders(req2, "gateway", DefaultGatewaySecret)
		resp2, err := checkoutClient.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		resp2.Body.Close()
		if resp2.StatusCode != http.StatusForbidden {
			t.Fatalf("bind as gateway caller: want 403, got %d", resp2.StatusCode)
		}

		// Nothing was created in Checkout.
		var orders int
		if err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.orders WHERE reservation_id = $1`, res.ReservationID).Scan(&orders); err != nil {
			t.Fatal(err)
		}
		if orders != 0 {
			t.Fatalf("invalid requests created %d orders", orders)
		}
	})

	t.Run("request retries, conflicting keys, and new keys on pending or confirmed orders", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "retry-co", 10, 2)
		r1 := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "retry-co", 2), 200, "")
		r2 := Reserve(t, gw, users[1].Token, "", reserveBody("s1", "retry-co", 1), 200, "")

		first := Checkout(t, gw, users[0].Token, "key-1", checkoutBody(r1.ReservationID), 200, "")

		// Same key with different JSON whitespace returns the same order.
		spaced := "{ \n \"reservation_id\" : \"" + r1.ReservationID + "\" \t }"
		if again := Checkout(t, gw, users[0].Token, "key-1", spaced, 200, ""); again.Body != first.Body {
			t.Fatalf("whitespace replay mismatch: want %s, got %s", first.Body, again.Body)
		}

		// Same key with a different reservation fails with IDEMPOTENCY_CONFLICT.
		Checkout(t, gw, users[0].Token, "key-1", checkoutBody(uuid.NewString()), 409, "IDEMPOTENCY_CONFLICT")

		// Another customer's identical key string is independent.
		other := Checkout(t, gw, users[1].Token, "key-1", checkoutBody(r2.ReservationID), 200, "")
		if other.ID == first.ID {
			t.Fatal("idempotency key leaked across customers")
		}

		// New key on an already PENDING order associates with existing order without charging again.
		if assoc := Checkout(t, gw, users[0].Token, "key-2", checkoutBody(r1.ReservationID), 200, ""); assoc.ID != first.ID || assoc.Order != "PENDING" {
			t.Fatalf("new key on PENDING order: want %s, got %s", first.Body, assoc.Body)
		}
		// Associated key is retained and rejects conflicting reuse.
		Checkout(t, gw, users[0].Token, "key-2", checkoutBody(uuid.NewString()), 409, "IDEMPOTENCY_CONFLICT")

		// Advance order to CONFIRMED; both old completed key and a brand-new key return CONFIRMED.
		if _, err := cs.Pool.Exec(t.Context(), `
			UPDATE checkout.orders
			SET status = 'CONFIRMED', fulfilling_attempt_id = current_attempt_id, confirmed_at = now()
			WHERE id = $1`, first.ID); err != nil {
			t.Fatal(err)
		}
		if replayed := Checkout(t, gw, users[0].Token, "key-1", checkoutBody(r1.ReservationID), 200, ""); replayed.ID != first.ID || replayed.Order != "CONFIRMED" {
			t.Fatalf("completed key did not return current status: %s", replayed.Body)
		}
		if newKey := Checkout(t, gw, users[0].Token, "key-3", checkoutBody(r1.ReservationID), 200, ""); newKey.ID != first.ID || newKey.Order != "CONFIRMED" {
			t.Fatalf("new key on CONFIRMED order: %s", newKey.Body)
		}

		// Exactly one attempt, one mock payment, and one OrderCreated event exist.
		var attempts, payments int
		if err := cs.Pool.QueryRow(t.Context(), `
			SELECT (SELECT count(*) FROM checkout.payment_attempts WHERE order_id = $1),
			       (SELECT count(*) FROM checkout.mock_payments WHERE order_id = $1)`, first.ID,
		).Scan(&attempts, &payments); err != nil {
			t.Fatal(err)
		}
		if attempts != 1 || payments != 1 || len(OrderEvents(t, cs.Pool, first.ID)) != 1 {
			t.Fatalf("retries duplicated work: attempts=%d payments=%d", attempts, payments)
		}
	})

	t.Run("polling returns 404 for missing or foreign orders and reads only Checkout data", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "poll-co", 5, 2)
		res := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "poll-co", 1), 200, "")
		co := Checkout(t, gw, users[0].Token, "poll-key", checkoutBody(res.ReservationID), 200, "")

		GetOrder(t, gw, users[0].Token, uuid.NewString(), 404, "ORDER_NOT_FOUND")
		GetOrder(t, gw, users[0].Token, "not-a-uuid", 404, "ORDER_NOT_FOUND")
		GetOrder(t, gw, users[1].Token, co.ID, 404, "ORDER_NOT_FOUND")

		// Stop Inventory completely; polling still succeeds from Checkout's own DB.
		cs.Inventory.Stop(t)
		ord := GetOrder(t, gw, users[0].Token, co.ID, 200, "")
		if ord.ID != co.ID || ord.OrderStatus != "PENDING" {
			t.Fatalf("poll failed while Inventory stopped: %s", ord.Body)
		}
		cs.Inventory.Restart(t)
		cs.Gateways[0].Restart(t)
	})
}

func callInventoryBind(t *testing.T, inventoryURL, resID, userID, orderID, attemptID string, wantStatus int) time.Time {
	t.Helper()
	payload, _ := json.Marshal(map[string]string{
		"user_id":            userID,
		"order_id":           orderID,
		"payment_attempt_id": attemptID,
	})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, inventoryURL+"/internal/reservations/"+resID+"/bind", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	auth.SetInternalHeaders(req, "checkout", DefaultCheckoutSecret)
	resp, err := checkoutClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != wantStatus {
		t.Fatalf("bind status: want %d, got %d", wantStatus, resp.StatusCode)
	}
	if wantStatus != http.StatusOK {
		return time.Time{}
	}
	var out struct {
		PaymentDeadline time.Time `json:"payment_deadline"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.PaymentDeadline.UTC()
}
