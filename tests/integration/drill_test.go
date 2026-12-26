package integration

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The hot product is a flash product, so its waiting room admits 200 a second.
var hot = listing{"store-001", "product-01"}

const (
	drillStores   = 4
	drillProducts = 20
	drillUnits    = 100  // Of each product at each store.
	hotRush       = 1000 // More units of the hot product when the sale opens.
	hotRestock    = 150  // Units of it added before each failure. They sell out.
	rushCustomers = 1400 // Customers who want one hot unit each.
	customerCount = 200  // Customers who keep shopping until the drill ends.
	salesPerStep  = 100  // Orders to confirm before, during and after a failure.
)

// TestSaleDrill runs a contended sale on two replicas of every service, takes
// Redis, RabbitMQ and one replica of each service away in turn, and checks that
// every promise of the flows still holds. It uses the services' defaults except
// for shorter Reservations, which let expiry take part. Run it with `make drill`.
func TestSaleDrill(t *testing.T) {
	if os.Getenv("BLINKUT_DRILL") == "" {
		t.Skip("set BLINKUT_DRILL=1, or run make drill")
	}
	s := NewStack(t)
	began := time.Now()
	sys := StartSystem(t, s, map[string][]string{
		"inventory": {"RESERVATION_TTL=20s", "PAYMENT_DEADLINE_TTL=45s"},
	})
	pool := testPool(t, s)
	gw := sys.Gateway.URL
	mustRunCommand(t, s, "seed", "-stores", fmt.Sprint(drillStores), "-units", fmt.Sprint(drillStores*drillProducts*drillUnits))
	seeded := map[listing]int64{}
	for store := range drillStores {
		for product := range drillProducts {
			seeded[listing{fmt.Sprintf("store-%03d", store+1), fmt.Sprintf("product-%02d", product+1)}] = drillUnits
		}
	}
	restock := func(units int64) {
		t.Helper()
		mustRunCommand(t, s, "restock", "-store", hot.store, "-product", hot.product, "-qty", fmt.Sprint(units))
		seeded[hot] += units
	}
	restock(hotRush)
	told := newLedger()
	customers := make([]*customer, customerCount)
	var signingIn sync.WaitGroup
	for i := range customers {
		phone := fmt.Sprintf("+9198%08d", i)
		signingIn.Go(func() {
			token, cookie := sys.signIn(t, phone, fmt.Sprintf("203.0.%d.%d", 113+i/200, 1+i%200))
			customers[i] = &customer{t: t, gw: gw, token: token, ledger: told}
			if i < 50 { // Enough to search the logs for.
				told.mu.Lock()
				sys.Secrets = append(sys.Secrets, cookie, phone[1:])
				told.mu.Unlock()
			}
		})
	}
	signingIn.Wait()
	if t.Failed() {
		t.FailNow()
	}
	loggedOut, _ := sys.signIn(t, "+919900000001", "203.0.100.1")
	doLogout(t, gw+"/api/auth/logout", loggedOut, "", nil)
	Eventually(t, 20*time.Second, func() bool {
		var ready bool
		err := pool.QueryRow(t.Context(), `SELECT count(*) = $1 FROM inventory.product_projection`, drillProducts).Scan(&ready)
		return err == nil && ready
	})
	waitForStockMatch(t, pool)
	t.Logf("%.0fs: system ready", time.Since(began).Seconds())

	// Some payments are captured only after their deadline, and are refunded.
	// One replica takes these before it joins the sale.
	sys.Checkouts[1].Restart(t, "MOCK_PAYMENT_PROFILE=late_success")
	for i, c := range customers[:5] {
		at := listing{"store-002", fmt.Sprintf("product-%02d", 2*i+2)}
		if c.checkout(sys.Checkouts[1].URL, c.reserve(at, 1)) == "" {
			t.Fatal("no order for a late capture")
		}
	}
	sys.Checkouts[1].Restart(t, "MOCK_PAYMENT_PROFILE=duplicate")

	// The opening rush: every Customer wants the same product at one store.
	hotEvents := watchBacklog(t, pool)
	rushing := EvalSetup(t, gw, "store-tokens", "product-tokens", 0, rushCustomers)
	opened := time.Now()
	var rush sync.WaitGroup
	for _, user := range rushing {
		rush.Go(func() {
			c := &customer{t: t, gw: gw, token: user.Token, ledger: told}
			if reservation := c.reserve(hot, 1); reservation != "" {
				if order := c.checkout(gw, reservation); order != "" {
					c.await(order)
				}
			}
		})
	}
	rush.Wait()
	t.Logf("%.0fs: rush of %d Customers for %d units ended after %.1fs", time.Since(began).Seconds(), rushCustomers, seeded[hot], time.Since(opened).Seconds())
	hotEvents.cleared(t, "after the rush")

	// The sale goes on while everything fails once.
	sale, closeSale := context.WithCancel(t.Context())
	defer closeSale()
	var shopping sync.WaitGroup
	for i, c := range customers {
		shopping.Go(func() {
			for n := i; sale.Err() == nil; n++ {
				at := hot
				if n%2 == 0 {
					at = listing{fmt.Sprintf("store-%03d", n%drillStores+1), fmt.Sprintf("product-%02d", n/2%drillProducts+1)}
				}
				c.shop(at, 1+n%2)
				pause(200 * time.Millisecond)
			}
		})
	}
	stage := func(name string, fail func(*testing.T)) {
		restock(hotRestock)
		waitForSales(t, pool, salesPerStep)
		start := time.Now()
		if !t.Run(name, fail) {
			closeSale()
			shopping.Wait()
			t.FailNow()
		}
		t.Logf("%.0fs: %s, took %.1fs", time.Since(began).Seconds(), name, time.Since(start).Seconds())
	}
	stage("Redis is lost during the sale", func(t *testing.T) {
		s.KillDependency(t, "redis")
		since := databaseTime(t, pool)
		for _, gateway := range sys.Gateways {
			// Ten guests at once are what opens the circuit to Redis (Flow 07
			// §7.7.2). They wait for Redis first, and after that no more.
			quick := 0
			Eventually(t, 15*time.Second, func() bool {
				const guests = 10
				start := time.Now()
				var browsing sync.WaitGroup
				for range guests {
					browsing.Go(func() {
						if got := browse(t.Context(), gateway.URL, hot.store); got.err != nil || got.status != 200 {
							t.Errorf("browsing without Redis: HTTP %d %s, %v", got.status, got.body, got.err)
						}
					})
				}
				browsing.Wait()
				if quick += guests; time.Since(start) > 500*time.Millisecond {
					quick = 0
				}
				return quick >= 20
			})
			for _, got := range []answered{
				get(t.Context(), gateway.URL, "/api/cart", "/api/cart", customers[0].token),
				get(t.Context(), gateway.URL, "/api/orders/"+hot.store, "/api/orders/{id}", loggedOut),
			} {
				if err := got.check(); got.status != 503 || err != nil {
					t.Errorf("%s without Redis: HTTP %d %s, %v, %v; want a documented 503", got.path, got.status, got.body, got.err, err)
				}
			}
		}
		t.Logf("%.0fs: browsing continues and protected routes are closed without Redis", time.Since(began).Seconds())
		for what, query := range map[string]string{
			"payment": `SELECT count(*) FROM checkout.orders WHERE confirmed_at > $1`,
			"expiry":  `SELECT count(*) FROM inventory.reservations WHERE status = 'EXPIRED' AND updated_at > $1`,
		} {
			Eventually(t, 30*time.Second, func() bool {
				var n int
				err := pool.QueryRow(t.Context(), query, since).Scan(&n)
				return err == nil && n > 0
			})
			t.Logf("%.0fs: %s continues without Redis", time.Since(began).Seconds(), what)
		}
		s.RestartDependency(t, "redis")
		Eventually(t, 30*time.Second, func() bool {
			return get(t.Context(), gw, "/api/cart", "/api/cart", customers[0].token).status == 200
		})
		t.Logf("%.0fs: protected routes are back", time.Since(began).Seconds())
		if got := get(t.Context(), gw, "/api/cart", "/api/cart", loggedOut); got.status != 401 {
			t.Errorf("a logged-out session after Redis lost its data: HTTP %d, %v; want 401", got.status, got.err)
		}
		waitForSales(t, pool, salesPerStep)
		t.Logf("%.0fs: sales are back", time.Since(began).Seconds())
	})
	stage("RabbitMQ is lost during the sale", func(t *testing.T) {
		s.KillDependency(t, "rabbitmq")
		waitForSales(t, pool, salesPerStep)
		s.RestartDependency(t, "rabbitmq")
	})
	for _, replicas := range [][]*Process{sys.Gateways, sys.Catalogs, sys.Inventories, sys.Checkouts, sys.Workers} {
		stage("one "+replicas[0].name+" is lost during the sale", func(t *testing.T) {
			if replicas[0] == sys.Gateways[0] {
				told.losesGateway()
			}
			replicas[0].Kill(t)
			waitForSales(t, pool, salesPerStep)
			replicas[0].Restart(t)
		})
	}
	waitForSales(t, pool, salesPerStep)
	closeSale()
	shopping.Wait()
	closed := time.Now()
	t.Logf("%.0fs: sale closed; refusals %v", time.Since(began).Seconds(), told.refused)
	if t.Failed() {
		return
	}

	checkFinalState(t, sys, pool, told, seeded)
	t.Logf("%.0fs: final state reached %.1fs after the sale closed", time.Since(began).Seconds(), time.Since(closed).Seconds())
	hotEvents.cleared(t, "in the end")
	sys.CheckLogs(t)
}

func databaseTime(t *testing.T, pool *pgxpool.Pool) (now time.Time) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// waitForSales waits for n more confirmed orders, so that each failure hits a
// sale that is running.
func waitForSales(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	since := databaseTime(t, pool)
	Eventually(t, time.Minute, func() bool {
		var sold int
		err := pool.QueryRow(t.Context(), `SELECT count(*) FROM checkout.orders WHERE confirmed_at > $1`, since).Scan(&sold)
		return err == nil && sold >= n
	})
}

// backlog follows how many events of the hot stock row wait to be published.
type backlog struct {
	pool    *pgxpool.Pool
	peak    atomic.Int64
	peakAge atomic.Int64 // Of the oldest one, in milliseconds.
}

func watchBacklog(t *testing.T, pool *pgxpool.Pool) *backlog {
	b := &backlog{pool: pool}
	ctx, stop := context.WithCancel(t.Context())
	var watching sync.WaitGroup
	watching.Go(func() {
		for ; ctx.Err() == nil; time.Sleep(100 * time.Millisecond) {
			if waiting, age, err := b.read(ctx); err == nil {
				b.peak.Store(max(b.peak.Load(), waiting))
				b.peakAge.Store(max(b.peakAge.Load(), age))
			}
		}
	})
	t.Cleanup(func() { stop(); watching.Wait() })
	return b
}

func (b *backlog) read(ctx context.Context) (waiting, ageMS int64, err error) {
	err = b.pool.QueryRow(ctx, `SELECT count(*), COALESCE(1000 * extract(epoch FROM clock_timestamp() - min(created_at)), 0)::bigint
		FROM inventory.outbox_events WHERE status <> 'PUBLISHED' AND aggregate_type = 'stock'
		AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)`, hot.store, hot.product).Scan(&waiting, &ageMS)
	return waiting, ageMS, err
}

// cleared waits until the backlog is empty and reports its peak and the rate
// at which the row's events were published.
func (b *backlog) cleared(t *testing.T, when string) {
	t.Helper()
	start := time.Now()
	left, _, _ := b.read(t.Context())
	Eventually(t, time.Minute, func() bool {
		waiting, _, err := b.read(t.Context())
		return err == nil && waiting == 0
	})
	var events, busiest int64
	if err := b.pool.QueryRow(t.Context(), `SELECT COALESCE(sum(n), 0)::bigint, COALESCE(max(n), 0) FROM (
			SELECT count(*) AS n FROM inventory.outbox_events WHERE aggregate_type = 'stock' AND status = 'PUBLISHED'
			AND aggregate_id = jsonb_build_object('store_id', $1::text, 'product_id', $2::text)
			GROUP BY date_trunc('second', published_at)) AS seconds`, hot.store, hot.product).Scan(&events, &busiest); err != nil {
		t.Fatal(err)
	}
	t.Logf("hot product outbox %s: %d events published, at most %d in a second; backlog peaked at %d events and %.1fs, %d were left and cleared in %.1fs",
		when, events, busiest, b.peak.Swap(0), float64(b.peakAge.Swap(0))/1000, left, time.Since(start).Seconds())
}
