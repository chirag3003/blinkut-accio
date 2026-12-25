package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The projector is down for longer than the stream keeps events.
func TestStockRecoveryAfterRetentionOvertakesTheProjector(t *testing.T) {
	s := NewStack(t)
	keepLittle(t, s, "inventory.stream")
	sale := StartSale(t, s, 1, append(rebuildInventoryEnv, "SNAPSHOT_PAGE_SIZE=2")...)
	sale.Catalog.Restart(t, rebuildCatalogEnv...)
	gw := sale.Gateways[0].URL
	milk := EvalSetup(t, gw, "s1", "milk", 8, 4)
	EvalSetup(t, gw, "s1", "idle", 3, 1)
	soldOut := EvalSetup(t, gw, "s1", "sold-out", 1, 1)
	EvalSetup(t, gw, "s2", "milk", 9, 1)
	// An unreadable event that nobody can assign to a product.
	publishStock(t, s, []byte(`{"not":"an event"`))
	waitForStockMatch(t, sale.Pool)
	Eventually(t, 10*time.Second, func() bool {
		return len(textRows(t, sale.Pool, `SELECT status FROM catalog.dead_letter_events`)) == 1
	})

	sale.Catalog.Stop(t)
	checkpoint := catalogCheckpoint(t, sale.Pool)
	Reserve(t, gw, soldOut[0].Token, "", reserveBody("s1", "sold-out", 1), 200, "")
	Reserve(t, gw, milk[0].Token, "", reserveBody("s1", "milk", 1), 200, "")
	duplicate := stockPayload(t, "s2", "milk", 1, 9)
	Eventually(t, 30*time.Second, func() bool {
		publishStock(t, s, slices.Repeat([][]byte{duplicate}, 50)...)
		return firstRetained(t, s, "inventory.stream") > checkpoint+1
	})

	// The live projector alerts and stops instead of going on past the gap.
	sale.Catalog.Restart(t)
	Eventually(t, 15*time.Second, func() bool {
		return bytes.Contains(sale.Catalog.Logs(t), []byte(`"catalog stream history lost"`))
	})
	waitForState(t, gw, "s1", "idle", unknown)
	waitForState(t, gw, "s2", "milk", unknown)
	stale := projectedStock(t, sale.Pool)
	out, err := projectionCommand(t, s, "catalog", "rebuild").CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("projection-recover")) {
		t.Fatalf("rebuilt without the baseline: %v\n%s", err, out)
	}
	if got := catalogCheckpoint(t, sale.Pool); got != checkpoint {
		t.Fatalf("checkpoint moved from %d to %d", checkpoint, got)
	}

	// A recovery that dies between two pages leaves everything as it was.
	pages := newPageProxy(t, sale.Inventories[0].URL)
	recoverEnv := "INVENTORY_URL=" + pages.URL
	var killed atomic.Pointer[exec.Cmd]
	pages.before(func(page int, _ http.ResponseWriter) bool {
		if page == 2 {
			_ = killed.Load().Process.Kill()
			return false
		}
		return true
	})
	cmd := projectionCommand(t, s, "catalog", "recover", recoverEnv)
	killed.Store(cmd)
	if err := cmd.Run(); err == nil {
		t.Fatal("the killed recovery succeeded")
	}
	if got := projectedStock(t, sale.Pool); !slices.Equal(got, stale) {
		t.Fatalf("an interrupted recovery changed the projection: %v", got)
	}
	waitForState(t, gw, "s1", "idle", unknown)

	// Next, one build fails on a page and one finds its snapshot expired. Then
	// stock changes just before and just after the snapshot of a third.
	watch := watchStock(t, []string{gw}, "s1", map[string][]string{
		"milk": {unknown, "LOW_STOCK 5"}, "idle": {unknown, "LOW_STOCK 4"}, "sold-out": {unknown, "OUT_OF_STOCK"},
	})
	reserveErr := make(chan error, 1)
	pages.before(func(page int, w http.ResponseWriter) bool {
		switch page {
		case 1: // The first page of the first build.
			w.WriteHeader(http.StatusBadGateway)
			return false
		case 3: // The second page of the second.
			if _, err := sale.Pool.Exec(context.Background(), `UPDATE inventory.snapshots SET expires_at = now()`); err != nil {
				t.Error(err)
			}
		case 4: // The first page of the third: its snapshot has this change too.
			mustRunCommand(t, s, "restock", "-store", "s1", "-product", "idle", "-qty", "1")
		case 5:
			res, err := TryReserve(context.Background(), gw, milk[1].Token, "", reserveBody("s1", "milk", 2))
			if err == nil && res.Status != http.StatusOK {
				t.Errorf("reserving during a recovery: HTTP %d %s", res.Status, res.Body)
			}
			reserveErr <- err
		}
		return true
	})
	log := mustProject(t, s, "catalog", "recover", recoverEnv)
	if err := <-reserveErr; err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains([]byte(log), []byte("SNAPSHOT_EXPIRED")) || bytes.Count([]byte(log), []byte("build discarded")) != 2 {
		t.Fatalf("want one failed page and one expired snapshot:\n%s", log)
	}
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 5)
	WaitForAvailability(t, gw, "s1", "idle", "LOW_STOCK", 4)
	WaitForAvailability(t, gw, "s1", "sold-out", "OUT_OF_STOCK", 0)
	waitForState(t, gw, "s2", "milk", "IN_STOCK")
	watch()
	waitForStockMatch(t, sale.Pool)
	// The snapshot covers what the unreadable event may have said.
	if got := textRows(t, sale.Pool, `SELECT status FROM catalog.dead_letter_events`); !slices.Equal(got, []string{"RESOLVED"}) {
		t.Fatalf("dead letters: %v", got)
	}

	// An event from before the snapshot arrives late, and then live ones.
	publishStock(t, s, stockPayload(t, "s1", "milk", 1, 8))
	Reserve(t, gw, milk[2].Token, "", reserveBody("s1", "milk", 1), 200, "")
	WaitForAvailability(t, gw, "s1", "milk", "LOW_STOCK", 4)
	waitForStockMatch(t, sale.Pool)
}

func TestProductRecovery(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	sale := StartSale(t, s, 1, append(rebuildInventoryEnv, "SNAPSHOT_PAGE_SIZE=1")...)
	sale.Catalog.Restart(t, "SNAPSHOT_PAGE_SIZE=1")
	gw := sale.Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 8, 2)
	EvalSetup(t, gw, "s1", "retired", 5, 1)
	EvalSetup(t, gw, "s1", "idle", 5, 1)
	mustRunCommand(t, s, "update-product", "-product", "retired", "-active=false")
	mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "9000")
	waitForProductMatch(t, sale.Pool)

	pgExec(t, sale.Pool, `
		UPDATE inventory.product_projection SET selling_price = 1, version = 999 WHERE product_id = 'milk';
		UPDATE inventory.product_projection SET is_active = TRUE WHERE product_id = 'retired';
		DELETE FROM inventory.product_projection WHERE product_id = 'idle'`)
	damaged := projectedProducts(t, sale.Pool)

	pages := newPageProxy(t, sale.Catalog.URL)
	recoverEnv := "CATALOG_URL=" + pages.URL
	open := holdSwap(t, sale.Pool, "inventory")
	first := startProjectionCommand(t, s, "inventory", "recover", recoverEnv)
	waitForHeldSwap(t, sale.Pool)
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	open()
	Eventually(t, 10*time.Second, func() bool {
		return bytes.Contains(sale.Inventories[0].Logs(t), []byte(`"inventory product projector paused"`))
	})
	// The projector stays paused: a new revision is not projected.
	mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "8000")
	ReadStream(t, s, "catalog.stream", 10*time.Second, ProductVersion("milk", 3))
	if got := projectedProducts(t, sale.Pool); !slices.Equal(got, damaged) {
		t.Fatalf("an interrupted recovery changed the projection: %v", got)
	}

	// While the next one reads its snapshot, a price changes and evaluation
	// setup adds a product. Its reservation must work at once, and afterwards.
	late := make(chan []EvalUser, 1)
	pages.before(func(page int, _ http.ResponseWriter) bool {
		if page == 2 {
			late <- EvalSetup(t, gw, "s1", "a-late-one", 5, 2)
			mustRunCommand(t, s, "update-product", "-product", "idle", "-price", "7000")
		}
		return true
	})
	mustProject(t, s, "inventory", "recover", recoverEnv)
	Reserve(t, gw, (<-late)[0].Token, "", reserveBody("s1", "a-late-one", 1), 200, "")
	waitForProductMatch(t, sale.Pool)
	Reserve(t, gw, users[0].Token, "", reserveAtBody("s1", "milk", 1, 3), 200, "")

	// The projector goes on with later revisions.
	mustRunCommand(t, s, "update-product", "-product", "milk", "-price", "7500")
	waitForProductMatch(t, sale.Pool)
	Reserve(t, gw, users[1].Token, "", reserveAtBody("s1", "milk", 1, 3), http.StatusConflict, "PRICE_CHANGED")

	if out, err := projectionCommand(t, s, "inventory", "rebuild").CombinedOutput(); err == nil {
		t.Fatalf("Inventory has no stock projection to rebuild:\n%s", out)
	}
}

func TestSnapshotRoutes(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 2, "SNAPSHOT_PAGE_SIZE=2")
	gw := sale.Gateways[0].URL
	for i, id := range []string{"a", "b", "c", "d", "e"} {
		EvalSetup(t, gw, "s1", id, int64(i), 1)
	}
	stocks := "/internal/inventory/snapshot"
	catalog, inventory := []string{"catalog", DefaultCatalogSecret}, []string{"inventory", DefaultInventorySecret}

	for _, tt := range []struct {
		url    string
		caller []string
		want   int
	}{
		{sale.Inventories[0].URL + stocks, []string{"", ""}, http.StatusUnauthorized},
		{sale.Inventories[0].URL + stocks, []string{"catalog", "wrong"}, http.StatusUnauthorized},
		{sale.Inventories[0].URL + stocks, inventory, http.StatusForbidden},
		{sale.Inventories[0].URL + stocks, []string{"checkout", DefaultCheckoutSecret}, http.StatusForbidden},
		{sale.Inventories[0].URL + stocks + "?cursor=nonsense", catalog, http.StatusBadRequest},
		{sale.Catalog.URL + "/internal/products/snapshot", catalog, http.StatusForbidden},
		{sale.Catalog.URL + "/internal/products/snapshot", inventory, http.StatusOK},
		{gw + stocks, catalog, http.StatusNotFound},
	} {
		if status, body := getSnapshot(t, tt.url, tt.caller, nil); status != tt.want {
			t.Errorf("%s as %q: want %d, got %d %s", tt.url, tt.caller[0], tt.want, status, body)
		}
	}

	// Stock changes after every page, and every page comes from the other
	// replica. All describe the moment of the first.
	want := []string{"a 0 1", "b 1 1", "c 2 1", "d 3 1", "e 4 1"}
	var got []string
	var last string
	cursor := ""
	for page := 0; ; page++ {
		var p struct {
			Items []struct {
				StoreID      string `json:"store_id"`
				ProductID    string `json:"product_id"`
				AvailableQty *int64 `json:"available_qty"`
				Version      int64  `json:"version"`
			} `json:"items"`
			NextCursor *string `json:"next_cursor"`
		}
		status, body := getSnapshot(t, sale.Inventories[page%2].URL+stocks+"?cursor="+url.QueryEscape(cursor), catalog, &p)
		if status != http.StatusOK || !bytes.Contains(body, []byte(`"next_cursor"`)) {
			t.Fatalf("page %d: HTTP %d %s", page, status, body)
		}
		for _, item := range p.Items {
			if item.StoreID != "s1" || item.AvailableQty == nil {
				t.Fatalf("page %d: %s", page, body)
			}
			line, _ := json.Marshal([]int64{*item.AvailableQty, item.Version})
			got = append(got, item.ProductID+" "+string(bytes.ReplaceAll(bytes.Trim(line, "[]"), []byte(","), []byte(" "))))
		}
		if p.NextCursor == nil {
			break
		}
		cursor, last = *p.NextCursor, *p.NextCursor
		EvalSetup(t, gw, "s1", "e", 40, 1)
		EvalSetup(t, gw, "s1", "f", 50, 1)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("snapshot %v, want %v", got, want)
	}

	pgExec(t, sale.Pool, `UPDATE inventory.snapshots SET expires_at = now()`)
	if status, body := getSnapshot(t, sale.Inventories[0].URL+stocks+"?cursor="+url.QueryEscape(last), catalog, nil); status != http.StatusGone || !bytes.Contains(body, []byte("SNAPSHOT_EXPIRED")) {
		t.Fatalf("expired snapshot: HTTP %d %s", status, body)
	}
}

func getSnapshot(t *testing.T, target string, caller []string, out any) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Service-Name", caller[0])
	req.Header.Set("X-Internal-Secret", caller[1])
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			t.Fatalf("%v: %s", err, body)
		}
	}
	return resp.StatusCode, body
}

// pageProxy stands between a recovery and the service with the snapshot.
type pageProxy struct {
	URL  string
	hook atomic.Pointer[pageHook]
}

type pageHook struct {
	pages atomic.Int64
	fn    func(page int, w http.ResponseWriter) bool
}

func newPageProxy(t *testing.T, target string) *pageProxy {
	t.Helper()
	upstream, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	p := &pageProxy{}
	forward := httputil.NewSingleHostReverseProxy(upstream)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := p.hook.Load(); h != nil && !h.fn(int(h.pages.Add(1)), w) {
			return
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	p.URL = server.URL
	return p
}

// before runs fn ahead of every page from now on, counted from 1. If it
// returns false, it has answered the request itself.
func (p *pageProxy) before(fn func(page int, w http.ResponseWriter) bool) {
	p.hook.Store(&pageHook{fn: fn})
}

// keepLittle makes a stream that is not declared yet drop its oldest events
// after some 20 KB.
func keepLittle(t *testing.T, s *Stack, stream string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "exec", "-u", "rabbitmq", s.prefix+"-rabbitmq", "rabbitmqctl", "set_policy",
		"keep-little", stream, `{"stream-max-segment-size-bytes":10000,"max-length-bytes":20000}`, "--apply-to", "streams")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("limit %s: %v\n%s", stream, err, out)
	}
}

func firstRetained(t *testing.T, s *Stack, stream string) int64 {
	t.Helper()
	offset := int64(-1)
	readFirst(t, s, stream, func(at int64) { offset = at })
	return offset
}

func projectedProducts(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	return textRows(t, pool, `SELECT concat_ws(' ', product_id, name, brand, image_url, quantity, unit,
		selling_price, is_active, is_flash_sale, version) FROM inventory.product_projection ORDER BY 1`)
}

// waitForProductMatch waits until Inventory has exactly Catalog's products.
func waitForProductMatch(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	var want, got []string
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last products in Catalog %v, in Inventory %v", want, got)
		}
	})
	Eventually(t, 15*time.Second, func() bool {
		want = textRows(t, pool, `SELECT concat_ws(' ', id, name, brand, image_url, quantity, unit,
			selling_price, is_active, is_flash_sale, price_version) FROM catalog.products ORDER BY 1`)
		got = projectedProducts(t, pool)
		return slices.Equal(want, got)
	})
}
