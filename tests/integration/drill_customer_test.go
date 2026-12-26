package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// ledger is what the Customers of a drill were told. The databases must agree
// with it in the end.
type ledger struct {
	mu           sync.Mutex
	reservations map[string]bool
	orders       map[string]string // Last status shown to its Customer.
	refused      map[string]int    // Answers that asked the Customer to try again.
	gatewayLost  time.Time         // When the drill killed a Gateway replica.
}

func newLedger() *ledger {
	return &ledger{reservations: map[string]bool{}, orders: map[string]string{}, refused: map[string]int{}}
}

func (l *ledger) reserved(id string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reservations[id] = true
}

func (l *ledger) ordered(id, status string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.orders[id] = status
}

func (l *ledger) refusal(what string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refused[what]++
}

func (l *ledger) losesGateway() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gatewayLost = time.Now()
}

// lostWithGateway reports whether a request sent at a time and still without an
// answer was cut off by the killed Gateway replica. Only a Gateway talks to
// Customers, so nothing else excuses a broken connection. An idle connection
// may be used once more just after the kill.
func (l *ledger) lostWithGateway(sent time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.gatewayLost.IsZero() && time.Now().After(l.gatewayLost) && sent.Before(l.gatewayLost.Add(time.Second))
}

// customer is one signed-in Customer who repeats every request with the same
// key until it gets a definite answer.
type customer struct {
	t      *testing.T
	gw     string
	token  string
	ledger *ledger
}

type listing struct{ store, product string }

// patience bounds how long a Customer waits for the system to recover.
const patience = 2 * time.Minute

// answered is what a Customer received.
type answered struct {
	status       int
	header       http.Header
	body         string
	err          error
	method, path string // The operation in OpenAPI.
}

func (a answered) code() string {
	var out struct{ Code string }
	json.Unmarshal([]byte(a.body), &out)
	return out.Code
}

// check reports how an answer differs from docs/openapi.yaml, which lists the
// code of every refusal.
func (a answered) check() error {
	return checkOpenAPI(a.path, a.method, a.status, a.header, a.body)
}

// persist repeats call until it is answered with something other than a reason
// to try again. It fails the drill if a status is not in expected, if any
// answer is not a documented one, or if there is none for no known reason.
func (c *customer) persist(call func() answered, expected ...int) (status int) {
	deadline := time.Now().Add(patience)
	for {
		sent := time.Now()
		got := call()
		what := got.method + " " + got.path
		switch {
		case got.err != nil && c.ledger.lostWithGateway(sent):
			c.ledger.refusal("connection lost with the killed gateway")
		case got.err != nil:
			c.t.Errorf("%s: no answer: %v", what, got.err)
			return 0
		default:
			if err := got.check(); err != nil {
				c.t.Errorf("%s: undocumented answer %d %s: %v", what, got.status, got.body, err)
				return 0
			}
			if slices.Contains(expected, got.status) && got.code() != "CHECKOUT_IN_PROGRESS" {
				return got.status
			}
			if got.status != 429 && got.status != 503 && got.code() != "CHECKOUT_IN_PROGRESS" {
				c.t.Errorf("%s: unexpected HTTP %d %s", what, got.status, got.body)
				return 0
			}
			c.ledger.refusal(fmt.Sprintf("%s: %d %s", what, got.status, got.code()))
		}
		if time.Now().After(deadline) || c.t.Context().Err() != nil {
			c.t.Errorf("%s: no definite answer within %s, last was HTTP %d %s (%v)", what, patience, got.status, got.body, got.err)
			return 0
		}
		pause(time.Second)
	}
}

// pause waits about d, so that Customers do not move in step.
func pause(d time.Duration) { time.Sleep(d*3/4 + rand.N(d/2)) }

// reserve returns no ID if the units are gone.
func (c *customer) reserve(at listing, qty int) (id string) {
	key := uuid.NewString()
	status := c.persist(func() answered {
		res, err := TryReserve(c.t.Context(), c.gw, c.token, key, reserveBody(at.store, at.product, qty))
		id = res.ReservationID
		return answered{res.Status, res.Header, res.Body, err, http.MethodPost, "/api/cart/reserve"}
	}, 200, 409)
	if status != 200 {
		return ""
	}
	c.ledger.reserved(id)
	return id
}

func (c *customer) checkout(gw, reservation string) (order string) {
	key := uuid.NewString()
	status := c.persist(func() answered {
		res, err := TryCheckout(c.t.Context(), gw, c.token, key, checkoutBody(reservation))
		order = res.ID
		return answered{res.Status, res.Header, res.Body, err, http.MethodPost, "/api/checkout"}
	}, 200, 409) // 409: the Reservation expired while the system was down.
	if status != 200 {
		return ""
	}
	c.ledger.ordered(order, "")
	return order
}

func (c *customer) cancel(reservation string) {
	c.persist(func() answered {
		res, err := tryCart(c.t.Context(), c.gw, c.token, http.MethodDelete, reservation, "")
		return answered{res.Status, res.Header, res.Body, err, http.MethodDelete, "/api/cart/reservations/{id}"}
	}, 204)
}

// await polls an order until its payment ended one way or another.
func (c *customer) await(order string) (status string) {
	for deadline := time.Now().Add(patience); time.Now().Before(deadline); pause(time.Second) {
		if c.persist(func() answered {
			res, err := TryGetOrder(c.t.Context(), c.gw, c.token, order)
			status = res.OrderStatus
			return answered{res.Status, res.Header, res.Body, err, http.MethodGet, "/api/orders/{id}"}
		}, 200) == 0 {
			return ""
		}
		c.ledger.ordered(order, status)
		if status != "PROCESSING" && status != "PENDING" {
			return status
		}
	}
	c.t.Errorf("order %s is still %s after %s", order, status, patience)
	return status
}

// shop is one visit: browse, reserve, then pay, cancel or walk away.
func (c *customer) shop(at listing, qty int) {
	c.persist(func() answered { return browse(c.t.Context(), c.gw, at.store) }, 200)
	reservation := c.reserve(at, qty)
	if reservation == "" {
		return
	}
	switch choice := rand.IntN(10); {
	case choice == 0:
		c.cancel(reservation)
		return
	case choice == 1:
		return // The Reservation expires.
	}
	order := c.checkout(c.gw, reservation)
	if order == "" {
		return
	}
	if c.await(order) != "PAYMENT_FAILED" {
		return
	}
	switch rand.IntN(3) {
	case 0:
		c.cancel(reservation)
	case 1:
		if c.checkout(c.gw, reservation) != "" {
			c.await(order)
		}
	default: // The order ends with its Reservation.
	}
}

// browse is a guest's store listing.
func browse(ctx context.Context, gw, store string) answered {
	return get(ctx, gw, "/api/stores/"+store+"/products", "/api/stores/{storeId}/products", "")
}

// get reads target, which belongs to a documented path.
func get(ctx context.Context, gw, target, path, token string) answered {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	got := answered{method: http.MethodGet, path: path}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, gw+target, nil)
	if err != nil {
		got.err = err
		return got
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := reserveClient.Do(req)
	if err != nil {
		got.err = err
		return got
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	got.status, got.header, got.body, got.err = resp.StatusCode, resp.Header, string(raw), err
	return got
}
