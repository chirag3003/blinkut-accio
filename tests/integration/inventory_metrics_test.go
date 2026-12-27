package integration

import (
	"context"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func allGaugesEqual(r *Receiver, service, metric string, want float64, wantReplicas int) bool {
	var count int
	for _, p := range r.Points(metric) {
		if p.Service != service {
			continue
		}
		if p.Value != want {
			return false
		}
		count++
	}
	return count == wantReplicas
}

func maxGauge(r *Receiver, service, metric string) (float64, int) {
	var best float64
	var count int
	for _, p := range r.Points(metric) {
		if p.Service != service {
			continue
		}
		if count == 0 || p.Value > best {
			best = p.Value
		}
		count++
	}
	return best, count
}

func assertNoIDLabels(t *testing.T, r *Receiver, service string, metrics []string, forbidden ...string) {
	t.Helper()
	uuidShape := regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	for _, name := range metrics {
		for _, p := range r.Points(name) {
			if p.Service != service {
				continue
			}
			for k, v := range p.Attributes {
				if strings.HasSuffix(k, "_id") || k == "store" || k == "product" || k == "customer" || k == "reservation" || uuidShape.MatchString(v) {
					t.Errorf("%s exported forbidden label %s=%q", name, k, v)
				}
				for _, bad := range forbidden {
					if bad != "" && strings.Contains(v, bad) {
						t.Errorf("%s leaked %q in label %s=%q", name, bad, k, v)
					}
				}
			}
		}
	}
}

// TestReservationMetrics compares exported Inventory counts and gauges against
// customer-observed outcomes in a contended sale covering creation, replays,
// sold-out rejections, confirmation, release and expiry.
func TestReservationMetrics(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success")
	cs.Inventory.Restart(t, append(receiver.Env(), "EXPIRY_SWEEP_INTERVAL=50ms", "INVENTORY_METRICS_INTERVAL=100ms")...)
	cs.Gateways[0].Restart(t, receiver.Env()...)
	gw := cs.Gateways[0].URL

	const seeded = 6
	const buyers = 10
	users := EvalSetup(t, gw, "s1", "metrics-item", seeded, buyers)
	body := reserveBody("s1", "metrics-item", 1)

	type winner struct {
		user EvalUser
		key  string
		res  ReserveResult
	}
	var winners []winner
	var soldOut int
	results := reserveAll(t, buyers, buyers, func(ctx context.Context, i int) (ReserveResult, error) {
		return TryReserve(ctx, gw, users[i].Token, "res-key-"+users[i].ID, body)
	})
	for i, res := range results {
		switch {
		case res.Status == 200:
			winners = append(winners, winner{user: users[i], key: "res-key-" + users[i].ID, res: res})
		case res.Status == 409 && res.Code == "INSUFFICIENT_STOCK":
			soldOut++
		default:
			t.Fatalf("unexpected reserve response %d %s", res.Status, res.Body)
		}
	}
	if len(winners) != seeded || soldOut != buyers-seeded {
		t.Fatalf("want %d winners and %d sold out, got %d and %d", seeded, buyers-seeded, len(winners), soldOut)
	}

	// Replay a keyed reservation three times and once unkeyed: HTTP observations
	// increase, created count must not.
	first := winners[0]
	for range 3 {
		again := Reserve(t, gw, first.user.Token, first.key, body, 200, "")
		if again.ReservationID != first.res.ReservationID {
			t.Fatalf("keyed replay changed reservation: %s vs %s", again.ReservationID, first.res.ReservationID)
		}
	}
	again := Reserve(t, gw, first.user.Token, "", body, 200, "")
	if again.ReservationID != first.res.ReservationID {
		t.Fatalf("unkeyed retry changed reservation: %s vs %s", again.ReservationID, first.res.ReservationID)
	}

	Eventually(t, 10*time.Second, func() bool {
		active, n := maxGauge(receiver, "inventory", "inventory.reservations.active")
		okReqs := receiver.Total("gateway", "http.server.request.duration", map[string]string{
			"http.route": "/api/cart/reserve", "outcome": "OK",
		})
		return n > 0 && active == seeded &&
			okReqs == float64(seeded+4) &&
			receiver.Total("inventory", "inventory.reservations.created", nil) == seeded &&
			receiver.Total("inventory", "inventory.reservations.sold_out", nil) == float64(soldOut)
	})

	// Confirm 2 reservations through Checkout.
	for i := range 2 {
		w := winners[i]
		order := Checkout(t, gw, w.user.Token, "co-"+w.res.ReservationID, checkoutBody(w.res.ReservationID), 200, "")
		Eventually(t, 15*time.Second, func() bool {
			got, err := TryGetOrder(t.Context(), gw, w.user.Token, order.ID)
			return err == nil && got.OrderStatus == "CONFIRMED"
		})
	}

	// Release 2 reservations via cancel, plus replay one cancel.
	for i := 2; i < 4; i++ {
		w := winners[i]
		expectCartResponse(t, gw, w.user.Token, http.MethodDelete, w.res.ReservationID, "", 204, "")
	}
	expectCartResponse(t, gw, winners[2].user.Token, http.MethodDelete, winners[2].res.ReservationID, "", 204, "")

	// Expire the remaining 2 reservations via the sweeper.
	for i := 4; i < 6; i++ {
		if _, err := cs.Pool.Exec(t.Context(),
			`UPDATE inventory.reservations SET expires_at = now() - interval '1 second' WHERE id = $1`,
			winners[i].res.ReservationID); err != nil {
			t.Fatal(err)
		}
	}

	Eventually(t, 10*time.Second, func() bool {
		active, n := maxGauge(receiver, "inventory", "inventory.reservations.active")
		return n > 0 && active == 0 &&
			receiver.Total("inventory", "inventory.reservations.created", nil) == seeded &&
			receiver.Total("inventory", "inventory.reservations.confirmed", nil) == 2 &&
			receiver.Total("inventory", "inventory.reservations.released", nil) == 2 &&
			receiver.Total("inventory", "inventory.reservations.expired", nil) == 2 &&
			receiver.Total("inventory", "inventory.reservations.sold_out", nil) == float64(soldOut) &&
			len(receiver.Points("inventory.stock.invariant_violations")) > 0 &&
			receiver.Total("inventory", "inventory.stock.invariant_violations", nil) == 0
	})

	CheckStock(t, cs.Pool, "s1", "metrics-item", seeded)
	assertNoIDLabels(t, receiver, "inventory", []string{
		"inventory.reservations.created",
		"inventory.reservations.expired",
		"inventory.reservations.released",
		"inventory.reservations.confirmed",
		"inventory.reservations.sold_out",
		"inventory.reservations.active",
		"inventory.stock.invariant_violations",
	}, "s1", "metrics-item", first.user.ID, first.res.ReservationID)
}

// TestStockInvariantViolationMetric checks that a healthy contended sale across
// replicas reports zero invariant violations and identical global active counts,
// and that an injected stock mismatch is counted when detected.
func TestStockInvariantViolationMetric(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	sale := StartSale(t, s, 2, "EXPIRY_SWEEP_INTERVAL=1h", "INVENTORY_METRICS_INTERVAL=100ms")
	restartInventories(t, sale, receiver.Env()...)
	gateway := func(i int) string { return sale.Gateways[i%2].URL }

	const seeded = 3
	users := EvalSetup(t, gateway(0), "s1", "inv-check", seeded, 5)
	body := reserveBody("s1", "inv-check", 1)
	var winners []struct {
		user EvalUser
		res  ReserveResult
	}
	for i, res := range reserveAll(t, len(users), len(users), func(ctx context.Context, i int) (ReserveResult, error) {
		return TryReserve(ctx, gateway(i), users[i].Token, "", body)
	}) {
		if res.Status == 200 {
			winners = append(winners, struct {
				user EvalUser
				res  ReserveResult
			}{user: users[i], res: res})
		}
	}
	if len(winners) != seeded {
		t.Fatalf("want %d winners, got %d", seeded, len(winners))
	}

	// Both replicas report the same global active count (3), so taking max yields 3
	// rather than double-counting 6, and invariant violations stay 0.
	Eventually(t, 10*time.Second, func() bool {
		return allGaugesEqual(receiver, "inventory", "inventory.reservations.active", seeded, 2) &&
			len(receiver.Points("inventory.stock.invariant_violations")) >= 2 &&
			receiver.Total("inventory", "inventory.stock.invariant_violations", nil) == 0
	})

	// Inject a cross-table mismatch (reserved disagrees with live reservations)
	// while still satisfying the stocks table's own CHECK constraint.
	EvalSetup(t, gateway(0), "s1", "corrupt", 5, 1)
	if _, err := sale.Pool.Exec(t.Context(),
		`UPDATE inventory.stocks SET available = 4, reserved = 1 WHERE store_id = 's1' AND product_id = 'corrupt'`,
	); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 10*time.Second, func() bool {
		return receiver.Total("inventory", "inventory.stock.invariant_violations", nil) >= 2
	})
	beforeWritePath := receiver.Total("inventory", "inventory.stock.invariant_violations", nil)

	// Also inject a write-path underflow: zero out reserved while a live
	// reservation still exists, then cancel it so ReturnStock hits the CHECK constraint.
	if _, err := sale.Pool.Exec(t.Context(),
		`UPDATE inventory.stocks SET available = total_stocked, reserved = 0 WHERE store_id = 's1' AND product_id = 'inv-check'`,
	); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 10*time.Second, func() bool {
		return receiver.Total("inventory", "inventory.stock.invariant_violations", nil) >= beforeWritePath+2
	})
	beforeCancel := receiver.Total("inventory", "inventory.stock.invariant_violations", nil)
	expectCartResponse(t, gateway(0), winners[0].user.Token, http.MethodDelete, winners[0].res.ReservationID, "", 503, "SERVICE_UNAVAILABLE")
	Eventually(t, 10*time.Second, func() bool {
		return receiver.Total("inventory", "inventory.stock.invariant_violations", nil) > beforeCancel
	})

	assertNoIDLabels(t, receiver, "inventory", []string{
		"inventory.reservations.active",
		"inventory.stock.invariant_violations",
	}, "s1", "inv-check", "corrupt", winners[0].user.ID, winners[0].res.ReservationID)
}

// TestWaitingRoomMetrics verifies joined, admitted, expired, depth and wait
// duration across two replicas, ensuring refreshes do not recount joins.
func TestWaitingRoomMetrics(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	receiver := NewReceiver(t)
	seedStores(t, s)
	sale := StartSale(t, s, 2,
		"WAITING_ROOM_ADMISSIONS=2",
		"WAITING_ROOM_INTERVAL=4s",
		"WAITING_ROOM_INACTIVITY=1500ms",
		"WAITING_ROOM_IDLE_TTL=30s",
		"INVENTORY_METRICS_INTERVAL=100ms",
	)
	restartInventories(t, sale, receiver.Env()...)
	gateway := func(i int) string { return sale.Gateways[i%2].URL }

	users := flashSetup(t, sale, "s1", "flash-metrics", 4, 6)
	body := reserveBody("s1", "flash-metrics", 1)

	var queue []EvalUser
	positions := map[string]int{}
	admittedNow := 0
	for i, res := range reserveAll(t, len(users), len(users), func(ctx context.Context, i int) (ReserveResult, error) {
		return TryReserve(ctx, gateway(i), users[i].Token, "", body)
	}) {
		if res.Status == 200 {
			admittedNow++
			continue
		}
		positions[users[i].ID] = place(t, res)
		queue = append(queue, users[i])
	}
	if admittedNow != 2 || len(queue) != 4 {
		t.Fatalf("want 2 admitted and 4 queued, got %d and %d", admittedNow, len(queue))
	}
	slices.SortFunc(queue, func(a, b EvalUser) int { return positions[a.ID] - positions[b.ID] })

	// Refresh every queued customer twice across both replicas: joined must stay 4.
	for round := range 2 {
		for i, user := range queue {
			wantPlace(t, gateway(i+round), user.Token, body, i+1)
		}
	}

	Eventually(t, 10*time.Second, func() bool {
		return allGaugesEqual(receiver, "inventory", "waiting_room.depth", 4, 2) &&
			receiver.Total("inventory", "waiting_room.joined", nil) == 4 &&
			receiver.Total("inventory", "waiting_room.admitted", nil) == 2 &&
			receiver.Total("inventory", "waiting_room.expired", nil) == 0
	})

	// Keep the first 3 queued customers polling until admitted; let the 4th abandon and expire.
	remaining := slices.Clone(queue[:3])
	var createdFromQueue, soldOutFromQueue int
	Eventually(t, 20*time.Second, func() bool {
		var next []EvalUser
		for i, user := range remaining {
			res, err := TryReserve(t.Context(), gateway(i), user.Token, "", body)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case res.Status == 200:
				createdFromQueue++
			case res.Status == 409 && res.Code == "INSUFFICIENT_STOCK":
				soldOutFromQueue++
			case res.Status == 429 && res.Code == "WAITING_ROOM":
				next = append(next, user)
			default:
				t.Fatalf("unexpected queued retry response %d %s", res.Status, res.Body)
			}
		}
		remaining = next
		return len(remaining) == 0
	})
	if createdFromQueue != 2 || soldOutFromQueue != 1 {
		t.Fatalf("want 2 created and 1 sold out from queue, got %d and %d", createdFromQueue, soldOutFromQueue)
	}

	Eventually(t, 10*time.Second, func() bool {
		return allGaugesEqual(receiver, "inventory", "waiting_room.depth", 0, 2) &&
			receiver.Total("inventory", "waiting_room.joined", nil) == 4 &&
			receiver.Total("inventory", "waiting_room.admitted", nil) == 5 &&
			receiver.Total("inventory", "waiting_room.expired", nil) == 1 &&
			receiver.Total("inventory", "waiting_room.wait.duration", nil) == 3 &&
			receiver.Total("inventory", "inventory.reservations.created", nil) == 4 &&
			receiver.Total("inventory", "inventory.reservations.sold_out", nil) == 1
	})

	CheckStock(t, sale.Pool, "s1", "flash-metrics", 4)
	assertNoIDLabels(t, receiver, "inventory", []string{
		"waiting_room.joined",
		"waiting_room.admitted",
		"waiting_room.expired",
		"waiting_room.depth",
		"waiting_room.wait.duration",
	}, "s1", "flash-metrics", queue[0].ID)
}
