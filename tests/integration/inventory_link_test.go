package integration

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"sync"
	"testing"
)

// InventoryLink stands between Checkout and Inventory, to lose or delay a
// command at an exact point. It forwards everything until told otherwise.
type InventoryLink struct {
	URL string

	mu        sync.Mutex
	inventory *httputil.ReverseProxy
	intercept func(c Command) *httptest.ResponseRecorder
	seen      []Command
	ended     chan struct{}
}

type Command struct {
	Action, Reservation, Body string
	// Forward runs the command in Inventory and returns its response.
	Forward func() *httptest.ResponseRecorder
	// Hold blocks until ready is closed, or the test ends.
	Hold func(ready <-chan struct{})
}

// StartCheckoutLinked is StartCheckout with every Checkout behind one link.
func StartCheckoutLinked(t *testing.T, s *Stack, replicas int, checkoutEnv ...string) (*CheckoutStack, *InventoryLink) {
	t.Helper()
	l := &InventoryLink{ended: make(chan struct{})}
	server := httptest.NewServer(l)
	t.Cleanup(func() {
		close(l.ended)
		server.Close()
	})
	l.URL = server.URL
	cs := StartCheckout(t, s, replicas, append(checkoutEnv, "INVENTORY_URL="+l.URL)...)
	target, err := url.Parse(cs.Inventory.URL)
	if err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	l.inventory = httputil.NewSingleHostReverseProxy(target)
	l.mu.Unlock()
	return cs, l
}

// Intercept handles later commands with fn. A nil response drops the
// connection without an answer. A nil fn forwards everything again.
func (l *InventoryLink) Intercept(fn func(Command) *httptest.ResponseRecorder) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.intercept = fn
}

// Seen returns the bodies of the commands of one kind for a reservation.
func (l *InventoryLink) Seen(action, reservation string) (bodies []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.seen {
		if c.Action == action && c.Reservation == reservation {
			bodies = append(bodies, c.Body)
		}
	}
	return bodies
}

func (l *InventoryLink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	c := Command{
		Action: path.Base(r.URL.Path), Reservation: path.Base(strings.TrimSuffix(path.Dir(r.URL.Path), "/")), Body: string(body),
	}
	l.mu.Lock()
	inventory, intercept := l.inventory, l.intercept
	l.seen = append(l.seen, c)
	l.mu.Unlock()
	c.Forward = func() *httptest.ResponseRecorder {
		req := r.Clone(context.Background()) // Survives a caller that dies.
		req.Body = io.NopCloser(bytes.NewReader(body))
		res := httptest.NewRecorder()
		inventory.ServeHTTP(res, req)
		return res
	}
	c.Hold = func(ready <-chan struct{}) {
		select {
		case <-ready:
		case <-l.ended:
		}
	}
	var res *httptest.ResponseRecorder
	if intercept == nil {
		res = c.Forward()
	} else {
		res = intercept(c)
	}
	if res == nil {
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Type", res.Header().Get("Content-Type"))
	w.WriteHeader(res.Code)
	w.Write(res.Body.Bytes())
}
