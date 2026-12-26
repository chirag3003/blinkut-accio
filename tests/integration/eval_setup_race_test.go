package integration

import (
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Setup ends the reservations of payments that are being confirmed. Both sides
// need the reservations and the stock row, so they must take them in one order.
func TestSetupDuringConfirmations(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual", "PAYMENT_WORKER_INTERVAL=50ms")
	gw := cs.Gateways[0].URL
	const confirming = 4

	for range 5 {
		users := EvalSetup(t, gw, "s1", "contended", 10, confirming)
		var orders []string
		for i, u := range users {
			held := Reserve(t, gw, u.Token, "", reserveBody("s1", "contended", 1), 200, "").ReservationID
			orders = append(orders, Checkout(t, gw, u.Token, fmt.Sprint("key-", i), checkoutBody(held), 200, "").ID)
		}
		// Every confirmation holds its reservation and waits for the stock row.
		release := lockInTx(t, cs.Pool, `SELECT 1 FROM inventory.stocks WHERE product_id = 'contended' FOR NO KEY UPDATE`)
		for _, order := range orders {
			sendEvent(t, gw, attemptEvent(t, cs, order, 1, "payment.succeeded"))
		}
		waitForBlocked(t, cs.Pool, "SellReservedStock", confirming)
		status := make(chan int, 1)
		go func() {
			resp, err := http.Post(gw+"/api/eval/setup", "application/json",
				strings.NewReader(`{"store_id":"s1","product_id":"contended","stock":7,"users":1}`))
			if err != nil {
				t.Errorf("setup: %v", err)
				status <- 0
				return
			}
			resp.Body.Close()
			status <- resp.StatusCode
		}()
		Eventually(t, 10*time.Second, func() bool {
			var n int
			err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&n)
			return err == nil && n > confirming
		})
		release()
		if got := <-status; got != 200 {
			t.Fatalf("setup: want 200, got %d", got)
		}
		if stock := CheckStock(t, cs.Pool, "s1", "contended", 1000); stock.Available != 7 || stock.Reserved != 0 {
			t.Fatalf("stock: %+v", stock)
		}
	}
	logs, err := exec.CommandContext(t.Context(), "docker", "logs", s.prefix+"-postgres").CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(logs), "deadlock detected"); n > 0 {
		t.Fatalf("%d deadlocks between setup and confirmations", n)
	}
}

// Not parallel: it measures setup against the Gateway's default timeout.
func TestSetupEndsManyReservations(t *testing.T) {
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	sale.Gateways[0].Restart(t, "PROXY_TIMEOUT=3s")
	gw := sale.Gateways[0].URL
	const live = 10_000
	EvalSetup(t, gw, "s1", "crowded", live, 1)
	pgExec(t, sale.Pool, fmt.Sprintf(`INSERT INTO inventory.reservations
		(id, user_id, store_id, product_id, qty, unit_price, price_version, status, expires_at)
		SELECT gen_random_uuid(), gen_random_uuid(), 's1', 'crowded', 1, 1, 1, 'ACTIVE', now() + interval '5 minutes'
		FROM generate_series(1, %d)`, live))
	pgExec(t, sale.Pool, `UPDATE inventory.stocks SET available = 0, reserved = total_stocked WHERE product_id = 'crowded'`)

	EvalSetup(t, gw, "s1", "crowded", 10, 1)
	stock := CheckStock(t, sale.Pool, "s1", "crowded", 10)
	if stock.Available != 10 || stock.Reserved != 0 {
		t.Fatalf("stock: %+v", stock)
	}
	evs := StockEvents(t, sale.Pool, "s1", "crowded")
	if int64(len(evs)) != stock.Version || stock.Version != live+2 {
		t.Fatalf("want one event for each of %d versions, got %d", stock.Version, len(evs))
	}
	if evs[1].EventType != "ReservationExpired" || !strings.Contains(string(evs[live].Data), fmt.Sprintf(`"available_qty": %d`, live)) &&
		!strings.Contains(string(evs[live].Data), fmt.Sprintf(`"available_qty":%d`, live)) {
		t.Fatalf("unexpected events: %s ... %s", evs[1].Data, evs[live].Data)
	}
}
