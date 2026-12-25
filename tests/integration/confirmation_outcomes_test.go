package integration

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestConfirmationOutcomes(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs, link := StartCheckoutLinked(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "PROXY_TIMEOUT=1s",
		"PAYMENT_WORKER_INTERVAL=50ms", "PAYMENT_RETRY_BASE=50ms", "PAYMENT_RETRY_CAP=200ms")
	gw := cs.Gateways[0].URL
	pay := func(t *testing.T, product string) (u EvalUser, reservation, order string) {
		t.Helper()
		u = EvalSetup(t, gw, "s1", product, 5, 1)[0]
		r := Reserve(t, gw, u.Token, "", reserveBody("s1", product, 2), 200, "")
		order = Checkout(t, gw, u.Token, "key-"+product, checkoutBody(r.ReservationID), 200, "").ID
		return u, r.ReservationID, order
	}
	capture := func(t *testing.T, order string) {
		t.Helper()
		body := manualSuccess(t, cs, order)
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
	}

	// The capture is saved before a confirmation is sent, so a deadline moved
	// from inside one cannot race the worker that expires unresolved payments.
	passDeadline := func(t *testing.T, table, column, id string) {
		if _, err := cs.Pool.Exec(t.Context(), `UPDATE `+table+` SET payment_deadline = now() - interval '1 hour' WHERE `+column+` = $1`, id); err != nil {
			t.Error(err)
		}
	}

	t.Run("uncertain answers repeat the same command", func(t *testing.T) {
		u, reservation, order := pay(t, "unsure")
		// The last reply waits for the test, so PENDING is seen after every
		// uncertain answer.
		answers := make(chan struct{})
		calls := 0
		var mu sync.Mutex
		link.Intercept(func(c Command) *httptest.ResponseRecorder {
			if c.Action != "confirm" {
				return c.Forward()
			}
			mu.Lock()
			calls++
			call := calls
			mu.Unlock()
			switch call {
			case 1: // Refused before Inventory did anything.
				// Checkout's copy of the deadline passes, but only Inventory decides.
				passDeadline(t, "checkout.payment_attempts", "order_id", order)
				res := httptest.NewRecorder()
				res.WriteHeader(http.StatusServiceUnavailable)
				return res
			case 2: // Sold, but the response is an error.
				c.Forward()
				res := httptest.NewRecorder()
				res.WriteHeader(http.StatusInternalServerError)
				return res
			case 3: // No response within the client's timeout.
				c.Hold(answers)
				return nil
			default:
				c.Hold(answers)
				return c.Forward()
			}
		})
		defer link.Intercept(nil)
		capture(t, order)
		Eventually(t, 10*time.Second, func() bool { return len(link.Seen("confirm", reservation)) >= 4 })
		if o := GetOrder(t, gw, u.Token, order, 200, ""); o.OrderStatus != "PENDING" || o.PaymentStatus != "SUCCEEDED" {
			t.Fatalf("uncertain confirmation changed the order: %s", o.Body)
		}
		close(answers)
		expectConfirmed(t, cs, u, order, "unsure")
		if bodies := link.Seen("confirm", reservation); len(slices.Compact(bodies)) != 1 {
			t.Fatalf("retries sent different commands: %q", bodies)
		}
	})

	t.Run("a definitive conflict stops the confirmation", func(t *testing.T) {
		u, reservation, order := pay(t, "refusal")
		link.Intercept(func(c Command) *httptest.ResponseRecorder {
			if c.Action == "confirm" && c.Reservation == reservation {
				passDeadline(t, "inventory.reservations", "id", reservation)
			}
			return c.Forward()
		})
		defer link.Intercept(nil)
		capture(t, order)
		Eventually(t, 5*time.Second, func() bool {
			return bytes.Contains(cs.Checkouts[0].Logs(t), []byte(`"reason":"RESERVATION_EXPIRED"`))
		})
		// A later order goes all the way while this one is left alone.
		other, _, sentinel := pay(t, "sentinel")
		capture(t, sentinel)
		expectConfirmed(t, cs, other, sentinel, "sentinel")
		if n := len(link.Seen("confirm", reservation)); n != 1 {
			t.Fatalf("refused confirmation was sent %d times", n)
		}
		if o := GetOrder(t, gw, u.Token, order, 200, ""); o.OrderStatus == "CONFIRMED" || o.PaymentStatus != "SUCCEEDED" {
			t.Fatalf("refused order: %s", o.Body)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "refusal", 5); stock.Available != 5 || stock.Sold != 0 {
			t.Fatalf("stock: %+v", stock)
		}
	})
}
