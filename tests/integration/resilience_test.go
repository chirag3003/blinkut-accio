package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Flow 07 §7.6. Every test saturates a group with work it holds open, by a
// database lock or a blocked upstream, and only then looks at what still works.

type answer struct {
	status           int
	code, retryAfter string
}

func (a answer) overloaded() bool {
	return a.status == 429 && a.code == "SERVICE_OVERLOADED" && a.retryAfter == "1"
}

func reserveAnswer(t *testing.T, gateway, token, key, body string) answer {
	r, err := TryReserve(t.Context(), gateway, token, key, body)
	if err != nil {
		t.Error(err)
	}
	return answer{r.Status, r.Code, r.Header.Get("Retry-After")}
}

// saturate fills a group that has one more caller than it has places: it sends
// holders first, waits until they are stuck, then sends two more. One of those
// takes the last place in the queue and the other must be refused at once. The
// returned function collects the answers still to come.
func saturate(t *testing.T, holders int, stuck func() bool, send func(i int) answer) (rest func() []answer) {
	t.Helper()
	answers := make(chan answer, holders+2)
	for i := range holders {
		go func() { answers <- send(i) }()
	}
	Eventually(t, 10*time.Second, stuck)
	for i := range 2 {
		go func() { answers <- send(holders + i) }()
	}
	if first := <-answers; !first.overloaded() {
		t.Fatalf("expected an immediate refusal, got %+v", first)
	}
	return func() []answer {
		var out []answer
		for range holders + 1 {
			out = append(out, <-answers)
		}
		return out
	}
}

// blockedQueries reports whether n database sessions are waiting for a lock.
func blockedQueries(t *testing.T, cs *CheckoutStack, n int) func() bool {
	return func() bool {
		var waiting int
		err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		return err == nil && waiting >= n
	}
}

// lockTable holds a table against readers until the returned function is called.
func lockTable(t *testing.T, cs *CheckoutStack, table string) (release func()) {
	t.Helper()
	tx, err := cs.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(t.Context()) })
	if _, err := tx.Exec(t.Context(), "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func wantAll(t *testing.T, got []answer, status int) {
	t.Helper()
	for _, a := range got {
		if a.status != status {
			t.Fatalf("held request answered %+v, want %d", a, status)
		}
	}
}

func TestLoadShedding(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var metrics []byte
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/metrics" {
			mu.Lock()
			metrics = append(metrics, body...)
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(collector.Close)

	s := NewStackWithoutBroker(t)
	cs := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=manual")
	gateway := cs.Gateways[0]
	gw, sale := gateway.URL, &Sale{Pool: cs.Pool}
	restartInventory := func(t *testing.T, env ...string) {
		t.Helper()
		cs.Inventory.Restart(t, env...)
		gateway.Restart(t)
	}

	t.Run("a saturated reservation group leaves other work running", func(t *testing.T) {
		restartInventory(t, "PG_CUSTOMER_MAX=2", "RESERVATION_CONCURRENCY=2",
			"RESERVATION_QUEUE_SIZE=1", "RESERVATION_QUEUE_TIMEOUT=1h",
			"OTEL_EXPORTER_OTLP_ENDPOINT="+collector.URL, "OTEL_METRIC_EXPORT_INTERVAL=200")
		hot := EvalSetup(t, gw, "s1", "hot", 10, 5)
		calm := EvalSetup(t, gw, "s1", "calm", 10, 3)
		hold := func(u EvalUser) string {
			return Reserve(t, gw, u.Token, "", reserveBody("s1", "calm", 2), 200, "").ReservationID
		}
		paying, cancelling, expiring := hold(calm[0]), hold(calm[1]), hold(calm[2])
		order := Checkout(t, gw, calm[0].Token, "calm-pay", checkoutBody(paying), 200, "").ID

		release := lockStock(t, sale, "s1", "hot")
		rest := saturate(t, 2, blockedQueries(t, cs, 2), func(i int) answer {
			return reserveAnswer(t, gw, hot[i].Token, "", reserveBody("s1", "hot", 1))
		})

		body := manualSuccess(t, cs, order)
		postWebhook(t, gw, body, "application/json", signature(body, webhookSecret, time.Now()), 200)
		Eventually(t, 10*time.Second, func() bool {
			return GetOrder(t, gw, calm[0].Token, order, 200, "").OrderStatus == "CONFIRMED"
		})
		makeOverdue(t, sale, expiring)
		waitForStatus(t, sale, expiring, "EXPIRED")
		req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, gw+"/api/cart/reservations/"+cancelling, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+calm[1].Token)
		resp, err := reserveClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.Fatalf("cancel: %d", resp.StatusCode)
		}
		if status, listing, err := getStoreListing(t, gw, "s1", ""); err != nil || status != 200 {
			t.Fatalf("guest read: %d %s %v", status, listing, err)
		}
		Eventually(t, 10*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, name := range []string{"resilience.queue.depth", "resilience.in_flight", "resilience.rejections",
				"resilience.pool.wait", "db.pool.connections", "reservation", "queue_full"} {
				if !bytes.Contains(metrics, []byte(name)) {
					return false
				}
			}
			return true
		})

		release()
		wantAll(t, rest(), 200)
		if stock := CheckStock(t, cs.Pool, "s1", "hot", 10); stock.Reserved != 3 {
			t.Fatalf("stock: %+v", stock)
		}
	})

	t.Run("waiting for a connection spends the wait budget", func(t *testing.T) {
		restartInventory(t, "PG_CUSTOMER_MAX=1", "RESERVATION_CONCURRENCY=10",
			"RESERVATION_QUEUE_TIMEOUT=200ms")
		u := EvalSetup(t, gw, "s1", "narrow", 10, 2)
		EvalSetup(t, gw, "s1", "other", 10, 1)
		release := lockStock(t, sale, "s1", "narrow")
		held := make(chan answer, 1)
		go func() { held <- reserveAnswer(t, gw, u[0].Token, "", reserveBody("s1", "narrow", 1)) }()
		Eventually(t, 10*time.Second, blockedQueries(t, cs, 1))
		for _, key := range []string{"", "narrow-key"} {
			if a := reserveAnswer(t, gw, u[1].Token, key, reserveBody("s1", "other", 1)); !a.overloaded() {
				t.Fatalf("key %q: %+v", key, a)
			}
		}
		release()
		wantAll(t, []answer{<-held}, 200)
		// The refused request did nothing, so its key is still free.
		Reserve(t, gw, u[1].Token, "narrow-key", reserveBody("s1", "other", 1), 200, "")
	})

	t.Run("a timeout after dispatch is not a rejection", func(t *testing.T) {
		restartInventory(t, "PG_CUSTOMER_MAX=5")
		gateway.Restart(t, "PROXY_TIMEOUT=1s")
		u := EvalSetup(t, gw, "s1", "slow", 10, 1)[0]
		release := lockStock(t, sale, "s1", "slow")
		Reserve(t, gw, u.Token, "slow-key", reserveBody("s1", "slow", 1), 503, "SERVICE_UNAVAILABLE")
		release()
		Reserve(t, gw, u.Token, "slow-key", reserveBody("s1", "slow", 1), 200, "")
		if stock := CheckStock(t, cs.Pool, "s1", "slow", 10); stock.Reserved != 1 {
			t.Fatalf("stock: %+v", stock)
		}
		gateway.Restart(t, "PROXY_TIMEOUT=15s")
	})

	t.Run("order reads and checkout shed at Checkout", func(t *testing.T) {
		cs.Checkouts[0].Restart(t,
			"ORDERS_CONCURRENCY=1", "ORDERS_QUEUE_SIZE=1", "ORDERS_QUEUE_TIMEOUT=1h",
			"CHECKOUT_CONCURRENCY=1", "CHECKOUT_QUEUE_SIZE=1", "CHECKOUT_QUEUE_TIMEOUT=1h")
		gateway.Restart(t)
		users := EvalSetup(t, gw, "s1", "bread", 10, 3)
		var holds []string
		for _, u := range users {
			holds = append(holds, Reserve(t, gw, u.Token, "", reserveBody("s1", "bread", 1), 200, "").ReservationID)
		}
		order := Checkout(t, gw, users[0].Token, "bread-0", checkoutBody(holds[0]), 200, "").ID

		release := lockTable(t, cs, "checkout.orders")
		reads := saturate(t, 1, blockedQueries(t, cs, 1), func(int) answer {
			r, err := TryGetOrder(t.Context(), gw, users[0].Token, order)
			if err != nil {
				t.Error(err)
			}
			return answer{r.Status, r.Code, r.Header.Get("Retry-After")}
		})
		release()
		wantAll(t, reads(), 200)

		release = lockTable(t, cs, "checkout.orders")
		buys := saturate(t, 1, blockedQueries(t, cs, 1), func(i int) answer {
			r, err := TryCheckout(t.Context(), gw, users[i].Token, "buy-bread", checkoutBody(holds[i]))
			if err != nil {
				t.Error(err)
			}
			return answer{r.Status, r.Code, r.Header.Get("Retry-After")}
		})
		release()
		wantAll(t, buys(), 200)
	})

	t.Run("catalog loads wait for a connection within the budget", func(t *testing.T) {
		cs.Catalog.Restart(t, "PG_CUSTOMER_MAX=1", "CATALOG_QUEUE_TIMEOUT=100ms")
		release := lockTable(t, cs, "catalog.categories")
		held := make(chan struct{})
		go func() {
			defer close(held)
			if resp, err := reserveClient.Get(cs.Catalog.URL + "/api/categories"); err == nil {
				resp.Body.Close()
			}
		}()
		Eventually(t, 10*time.Second, blockedQueries(t, cs, 1))
		resp, err := reserveClient.Get(cs.Catalog.URL + "/api/stores/s1/products")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 429 || !strings.Contains(string(body), "SERVICE_OVERLOADED") || resp.Header.Get("Retry-After") != "1" {
			t.Fatalf("listing with no connection free: %d %s", resp.StatusCode, body)
		}
		release()
		<-held
	})
}

// The Gateway sheds what it cannot forward without calling the dependency.
func TestGatewaySheds(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	var calls atomic.Int32
	open := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-open
	}))
	t.Cleanup(upstream.Close)
	letThrough := sync.OnceFunc(func() { close(open) })
	t.Cleanup(letThrough) // Runs before Close, which waits for the handlers.
	gateway := s.Start(t, "gateway", "CATALOG_URL="+upstream.URL, "CHECKOUT_URL="+upstream.URL, "PROXY_TIMEOUT=30s",
		"CATALOG_CONCURRENCY=1", "CATALOG_QUEUE_SIZE=1", "CATALOG_QUEUE_TIMEOUT=1h",
		"WEBHOOK_CONCURRENCY=1", "WEBHOOK_QUEUE_SIZE=1", "WEBHOOK_QUEUE_TIMEOUT=1h")

	send := func(method, path, body string) answer {
		req, err := http.NewRequestWithContext(t.Context(), method, gateway.URL+path, strings.NewReader(body))
		if err != nil {
			t.Error(err)
			return answer{}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Signature", signature(body, webhookSecret, time.Now()))
		resp, err := reserveClient.Do(req)
		if err != nil {
			t.Error(err)
			return answer{}
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		a := answer{status: resp.StatusCode, retryAfter: resp.Header.Get("Retry-After")}
		if strings.Contains(string(raw), "SERVICE_OVERLOADED") {
			a.code = "SERVICE_OVERLOADED"
		}
		return a
	}
	reached := func(n int32) func() bool { return func() bool { return calls.Load() == n } }

	products := saturate(t, 1, reached(1), func(int) answer { return send(http.MethodGet, "/api/stores/s1/products", "") })
	// Webhooks have their own places while catalog reads are full.
	hooks := saturate(t, 1, reached(2), func(int) answer { return send(http.MethodPost, "/api/payments/webhook", "{}") })
	if calls.Load() != 2 {
		t.Fatalf("a refused request reached the dependency: %d calls", calls.Load())
	}
	letThrough()
	wantAll(t, products(), 200)
	wantAll(t, hooks(), 200)
}

// Slow cart requests keep to their own places, so they cannot use up the
// connections that reservations need.
func TestCartRequestsLeaveRoomForReservations(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	inventory, gateway := sale.Inventories[0], sale.Gateways[0]
	users := EvalSetup(t, gateway.URL, "s1", "milk", 100, 5)
	cart := func(method, reservation, body string) answer {
		path := "/api/cart"
		if reservation != "" {
			path += "/reservations/" + reservation
		}
		req, err := http.NewRequestWithContext(t.Context(), method, gateway.URL+path, strings.NewReader(body))
		if err != nil {
			t.Error(err)
			return answer{}
		}
		req.Header.Set("Authorization", "Bearer "+users[0].Token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := reserveClient.Do(req)
		if err != nil {
			t.Error(err)
			return answer{}
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		validateLive(t, resp, raw)
		var out ReserveResult
		_ = json.Unmarshal(raw, &out)
		return answer{resp.StatusCode, out.Code, resp.Header.Get("Retry-After")}
	}

	target, err := url.Parse(inventory.URL)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(target)
	var held atomic.Int32
	var open atomic.Pointer[chan struct{}]
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/cart" {
			gate := *open.Load()
			held.Add(1)
			<-gate
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(slow.Close)
	// hold keeps cart reads at Inventory until the returned function is called.
	hold := func() (letThrough func()) {
		gate := make(chan struct{})
		held.Store(0)
		open.Store(&gate)
		letThrough = sync.OnceFunc(func() { close(gate) })
		t.Cleanup(letThrough) // Runs before Close, which waits for the handlers.
		return letThrough
	}
	read := func(n int) <-chan answer {
		answers := make(chan answer, n)
		for range n {
			go func() { answers <- cart(http.MethodGet, "", "") }()
		}
		return answers
	}

	t.Run("reservations go through while cart reads are stuck", func(t *testing.T) {
		// The released reads reach Inventory together and queue for its database
		// connections, and the Gateway holds them while the rest are answered.
		// Neither wait is what this checks, so a slow machine must not end it.
		inventory.Restart(t, "CART_READ_QUEUE_TIMEOUT=30s", "RESERVATION_QUEUE_TIMEOUT=30s")
		gateway.Restart(t, "INVENTORY_URL="+slow.URL, "PROXY_TIMEOUT=30s")
		letThrough := hold()
		answers := read(700)
		for range 500 { // Flow 07 §7.6: 200 in flight, 200 waiting for 100 ms.
			if a := <-answers; !a.overloaded() {
				t.Fatalf("cart read: %+v", a)
			}
		}
		for _, u := range users[1:4] {
			Reserve(t, gateway.URL, u.Token, "", reserveBody("s1", "milk", 1), 200, "")
		}
		letThrough()
		for range 200 {
			wantAll(t, []answer{<-answers}, 200)
		}
	})

	t.Run("a Gateway without a free connection sheds the request", func(t *testing.T) {
		gateway.Restart(t, "INVENTORY_URL="+slow.URL, "PROXY_MAX_CONNS=1")
		letThrough := hold()
		first := read(1)
		Eventually(t, 10*time.Second, func() bool { return held.Load() == 1 })
		if a := cart(http.MethodGet, "", ""); !a.overloaded() {
			t.Fatalf("no free connection: %+v", a)
		}
		letThrough()
		wantAll(t, []answer{<-first}, 200)
	})

	t.Run("Inventory sheds cart reads and edits itself", func(t *testing.T) {
		inventory.Restart(t, "CART_READ_CONCURRENCY=1", "CART_READ_QUEUE_SIZE=1", "CART_READ_QUEUE_TIMEOUT=1h",
			"CART_EDIT_CONCURRENCY=1", "CART_EDIT_QUEUE_SIZE=1", "CART_EDIT_QUEUE_TIMEOUT=1h")
		gateway.Restart(t, "INVENTORY_URL="+inventory.URL, "PROXY_MAX_CONNS=512")
		reservation := Reserve(t, gateway.URL, users[0].Token, "", reserveBody("s1", "milk", 1), 200, "").ReservationID
		cs := &CheckoutStack{Pool: sale.Pool}
		for _, send := range []func(int) answer{
			func(int) answer { return cart(http.MethodGet, "", "") },
			func(int) answer { return cart(http.MethodPatch, reservation, `{"qty":2}`) },
		} {
			release := lockTable(t, cs, "inventory.reservations")
			rest := saturate(t, 1, blockedQueries(t, cs, 1), send)
			release()
			wantAll(t, rest(), 200)
		}
	})
}

// Redis is not needed to serve webhooks, browse a store, confirm or expire, so
// a replica must come up without it.
func TestServicesStartWithoutRedis(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	s.KillDependency(t, "redis")
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	user := EvalSetup(t, gw, "s1", "milk", 5, 1)[0]
	Eventually(t, 10*time.Second, func() bool {
		status, _, err := getStoreListing(t, gw, "s1", "")
		return err == nil && status == http.StatusOK
	})
	Reserve(t, gw, user.Token, "", reserveBody("s1", "milk", 1), 503, "SERVICE_UNAVAILABLE")
	s.RestartDependency(t, "redis")
	Eventually(t, 15*time.Second, func() bool {
		res, err := TryReserve(t.Context(), gw, user.Token, "", reserveBody("s1", "milk", 1))
		return err == nil && res.Status == http.StatusOK
	})
}
