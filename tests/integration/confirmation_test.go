package integration

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"blinkut/internal/auth"

	"github.com/google/uuid"
)

func confirmReservation(t *testing.T, inventory, reservation, order, attempt string, want int) {
	t.Helper()
	body := fmt.Sprintf(`{"order_id":%q,"payment_attempt_id":%q}`, order, attempt)
	req, err := http.NewRequestWithContext(t.Context(), "POST", inventory+"/internal/reservations/"+reservation+"/confirm", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	auth.SetInternalHeaders(req, "checkout", DefaultCheckoutSecret)
	resp, err := checkoutClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("confirm: got %d, want %d", resp.StatusCode, want)
	}
}

func TestInventoryConfirmation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1, "EXPIRY_SWEEP_INTERVAL=1h")
	gw, inv := sale.Gateways[0].URL, sale.Inventories[0].URL
	users := EvalSetup(t, gw, "s1", "apples", 5, 2)
	for i, user := range users {
		res := Reserve(t, gw, user.Token, "", reserveBody("s1", "apples", 2), 200, "")
		id, order, attempt := res.ReservationID, uuid.NewString(), uuid.NewString()
		callInventoryBind(t, inv, id, user.ID, order, attempt, 200)
		confirmReservation(t, inv, id, order, uuid.NewString(), 409)
		confirmReservation(t, inv, id, uuid.NewString(), attempt, 409)
		if i == 0 {
			confirmReservation(t, inv, id, order, attempt, 200)
		}
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.reservations SET payment_deadline=now() WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			confirmReservation(t, inv, id, order, attempt, 200)
			confirmReservation(t, inv, id, order, uuid.NewString(), 409)
		} else {
			confirmReservation(t, inv, id, order, attempt, 409)
		}
	}
	events := StockEvents(t, sale.Pool, "s1", "apples")
	if len(events) != 5 || events[2].EventType != "StockConfirmed" || events[4].EventType != "ReservationExpired" {
		t.Fatalf("unexpected stock events: %+v", events)
	}
	if stock := CheckStock(t, sale.Pool, "s1", "apples", 5); stock.Sold != 2 || stock.Available != 3 || stock.Reserved != 0 {
		t.Fatalf("unexpected counters: %+v", stock)
	}
}
