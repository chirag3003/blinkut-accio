package integration

import (
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestCartRaces(t *testing.T) {
	t.Parallel()
	cs := StartCheckout(t, NewStackWithoutBroker(t), 1, "MOCK_PAYMENT_PROFILE=manual")
	gw := cs.Gateways[0].URL
	sale := &Sale{Pool: cs.Pool}

	t.Run("checkout binds the quantity committed by a competing edit", func(t *testing.T) {
		const product = "edit-before-bind"
		user := EvalSetup(t, gw, "s1", product, 5, 1)[0]
		id := Reserve(t, gw, user.Token, "", reserveBody("s1", product, 1), 200, "").ReservationID
		unlock := lockStock(t, sale, "s1", product)
		edit := startCartRequest(t, gw, user.Token, http.MethodPatch, id, `{"qty":2}`)
		// The edit owns the reservation and is waiting for our stock lock.
		waitForBlocked(t, sale.Pool, "ReserveStock", 1)
		var wg sync.WaitGroup
		var checkout CheckoutResult
		var checkoutErr error
		wg.Go(func() {
			checkout, checkoutErr = TryCheckout(t.Context(), gw, user.Token, "edit-before-bind", checkoutBody(id))
		})
		waitForBlocked(t, sale.Pool, "LockReservationByID", 1)
		unlock()
		wg.Wait()
		edit(200, "")
		if checkoutErr != nil || checkout.Status != 200 {
			t.Fatalf("checkout: %d %s (%v)", checkout.Status, checkout.Body, checkoutErr)
		}
		order := GetOrder(t, gw, user.Token, checkout.ID, 200, "")
		if order.Qty == nil || *order.Qty != 2 || order.Amount == nil || *order.Amount != 20000 {
			t.Fatalf("checkout did not bind the edited quantity: %s", order.Body)
		}
		expectCartResponse(t, gw, user.Token, http.MethodPatch, id, `{"qty":3}`, 409, "RESERVATION_CONFLICT")
		expectCartResponse(t, gw, user.Token, http.MethodDelete, id, "", 409, "RESERVATION_CONFLICT")

		body := manualSuccess(t, cs, checkout.ID)
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
		Eventually(t, 8*time.Second, func() bool {
			return GetOrder(t, gw, user.Token, checkout.ID, 200, "").OrderStatus == "CONFIRMED"
		})
		expectCartResponse(t, gw, user.Token, http.MethodPatch, id, `{"qty":3}`, 409, "RESERVATION_CONFLICT")
		expectCartResponse(t, gw, user.Token, http.MethodDelete, id, "", 409, "RESERVATION_CONFLICT")
		if cart := getCart(t, gw, user.Token); len(cart.Items) != 0 {
			t.Fatalf("confirmed reservation is still in cart: %+v", cart)
		}
		if stock := CheckStock(t, sale.Pool, "s1", product, 5); stock.Sold != 2 || stock.Available != 3 || stock.Version != 4 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})

	t.Run("an edit behind cancellation cannot adjust stock", func(t *testing.T) {
		const product = "cancel-before-edit"
		user := EvalSetup(t, gw, "s1", product, 8, 1)[0]
		id := Reserve(t, gw, user.Token, "", reserveBody("s1", product, 5), 200, "").ReservationID
		unlock := lockStock(t, sale, "s1", product)
		cancel := startCartRequest(t, gw, user.Token, http.MethodDelete, id, "")
		// Cancellation owns the reservation; it cannot commit before we unlock stock.
		waitForBlocked(t, sale.Pool, "ReturnStock", 1)
		edit := startCartRequest(t, gw, user.Token, http.MethodPatch, id, `{"qty":8}`)
		waitForBlocked(t, sale.Pool, "LockOwnedReservation", 1)
		unlock()
		cancel(204, "")
		edit(409, "RESERVATION_RELEASED")
		checkCartReturn(t, sale, product, id, "ReservationReleased", 5, 8)
	})

	t.Run("an edit, cancellation and lazy expiry wait for the sweeper's stock return", func(t *testing.T) {
		cs.Inventory.Restart(t, "EXPIRY_SWEEP_INTERVAL=50ms")
		cs.Gateways[0].Restart(t)
		const product = "expiry-before-edit"
		user := EvalSetup(t, gw, "s1", product, 8, 1)[0]
		id := Reserve(t, gw, user.Token, "", reserveBody("s1", product, 5), 200, "").ReservationID
		unlock := lockStock(t, sale, "s1", product)
		makeOverdue(t, sale, id)
		// Force the sweeper to claim first by withholding its stock row.
		waitForBlocked(t, sale.Pool, "ReturnStock", 1)
		edit := startCartRequest(t, gw, user.Token, http.MethodPatch, id, `{"qty":8}`)
		cancel := startCartRequest(t, gw, user.Token, http.MethodDelete, id, "")
		var wg sync.WaitGroup
		var replacement ReserveResult
		var reserveErr error
		wg.Go(func() {
			replacement, reserveErr = TryReserve(t.Context(), gw, user.Token, "", reserveBody("s1", product, 1))
		})
		waitForBlocked(t, sale.Pool, "LockOwnedReservation", 2)
		waitForBlocked(t, sale.Pool, "LockLiveReservation", 1)
		unlock()
		wg.Wait()
		edit(409, "RESERVATION_EXPIRED")
		cancel(204, "")
		if reserveErr != nil || replacement.Status != 200 || replacement.ReservationID == id {
			t.Fatalf("want a fresh reservation: %d %s (%v)", replacement.Status, replacement.Body, reserveErr)
		}
		wantExpired(t, sale, "s1", product, id)
		if stock := CheckStock(t, sale.Pool, "s1", product, 8); stock.Available != 7 || stock.Reserved != 1 || stock.Version != 4 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})
}

func startCartRequest(t *testing.T, gw, token, method, id, request string) func(int, string) {
	t.Helper()
	type result struct {
		response ReserveResult
		err      error
	}
	done := make(chan result, 1)
	go func() {
		res, err := tryCart(t.Context(), gw, token, method, id, request)
		done <- result{res, err}
	}()
	return func(status int, code string) {
		t.Helper()
		got := <-done
		if got.err != nil || got.response.Status != status || got.response.Code != code {
			t.Fatalf("%s cart: want %d %q, got %d %s (%v)", method, status, code, got.response.Status, got.response.Body, got.err)
		}
	}
}
