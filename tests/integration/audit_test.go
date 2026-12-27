package integration

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type auditOutput struct {
	Inventory struct {
		TakenAt time.Time `json:"taken_at"`
		Pairs   []struct {
			StoreID   string `json:"store_id"`
			ProductID string `json:"product_id"`
			Stock     *struct {
				TotalStocked int64 `json:"total_stocked"`
				Available    int64 `json:"available"`
				Reserved     int64 `json:"reserved"`
				Sold         int64 `json:"sold"`
				Version      int64 `json:"version"`
			} `json:"stock"`
			LiveUnits      int64 `json:"live_units"`
			ConfirmedUnits int64 `json:"confirmed_units"`
			Reservations   []struct {
				ID        string    `json:"id"`
				UserID    string    `json:"user_id"`
				Qty       int64     `json:"qty"`
				Status    string    `json:"status"`
				ExpiresAt time.Time `json:"expires_at"`
			} `json:"reservations"`
		} `json:"pairs"`
	} `json:"inventory"`
	Checkout struct {
		TakenAt time.Time `json:"taken_at"`
		Orders  []struct {
			ID            string     `json:"id"`
			UserID        string     `json:"user_id"`
			ReservationID string     `json:"reservation_id"`
			Status        string     `json:"status"`
			FulfillingID  *string    `json:"fulfilling_attempt_id"`
			Amount        int64      `json:"amount"`
			ConfirmedAt   *time.Time `json:"confirmed_at"`
		} `json:"orders"`
		Attempts []struct {
			ID            string     `json:"id"`
			OrderID       string     `json:"order_id"`
			PaymentID     string     `json:"payment_id"`
			PaymentStatus string     `json:"payment_status"`
			Deadline      *time.Time `json:"payment_deadline"`
		} `json:"attempts"`
		Payments []struct {
			PaymentID string `json:"payment_id"`
			AttemptID string `json:"payment_attempt_id"`
			Amount    int64  `json:"amount"`
			Scenario  string `json:"scenario"`
			Status    string `json:"status"`
		} `json:"payments"`
		Refunds []struct{} `json:"refunds"`
		Inbox   []struct {
			EventType string `json:"event_type"`
			PaymentID string `json:"payment_id"`
			Status    string `json:"status"`
		} `json:"inbox"`
		Events []struct {
			OrderID   string `json:"order_id"`
			EventType string `json:"event_type"`
		} `json:"events"`
	} `json:"checkout"`
}

func runAudit(t *testing.T, s *Stack, args ...string) auditOutput {
	t.Helper()
	raw, err := operatorCommand(t, s, "audit", args...).Output()
	if err != nil {
		t.Fatalf("audit %v: %v\n%s", args, err, raw)
	}
	var out auditOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("audit output is not JSON: %v\n%s", err, raw)
	}
	return out
}

// TestAuditCommand checks the snapshot that the load test's verdict rests on.
func TestAuditCommand(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	const units, customers = 20, 60
	users := EvalSetup(t, gw, "s1", "milk", units, customers)

	t.Run("a snapshot taken during the contest is consistent", func(t *testing.T) {
		var contest sync.WaitGroup
		for _, user := range users {
			contest.Go(func() {
				if _, err := TryReserve(t.Context(), gw, user.Token, "", reserveBody("s1", "milk", 1)); err != nil {
					t.Error(err)
				}
			})
		}
		defer contest.Wait()
		ended := make(chan struct{})
		go func() { contest.Wait(); close(ended) }()
		for running := true; running; {
			select {
			case <-ended:
				running = false
			default:
			}
			pair := runAudit(t, s, "-pair", "s1/milk").Inventory.Pairs[0]
			var listed int64
			for _, r := range pair.Reservations {
				listed += r.Qty
			}
			if st := pair.Stock; st.Available+st.Reserved+st.Sold != units || st.Reserved != pair.LiveUnits || listed != pair.LiveUnits {
				t.Fatalf("inconsistent snapshot: stock %+v, %d live units, %d listed", *st, pair.LiveUnits, listed)
			}
		}
	})

	t.Run("every reservation is listed with its owner", func(t *testing.T) {
		start := time.Now()
		out := runAudit(t, s, "-pair", "s1/milk", "-pair", "s1/ghost")
		if at := out.Inventory.TakenAt; at.Before(start.Add(-time.Minute)) || at.After(time.Now().Add(time.Minute)) {
			t.Errorf("snapshot time: %s", at)
		}
		if len(out.Inventory.Pairs) != 2 {
			t.Fatalf("want both requested pairs, got %+v", out.Inventory.Pairs)
		}
		milk, ghost := out.Inventory.Pairs[0], out.Inventory.Pairs[1]
		if ghost.ProductID != "ghost" || ghost.Stock != nil || ghost.Reservations == nil || len(ghost.Reservations) != 0 {
			t.Errorf("a pair without a stock row: %+v", ghost)
		}
		if milk.Stock.TotalStocked != units || milk.Stock.Reserved != units || milk.ConfirmedUnits != 0 || len(milk.Reservations) != units {
			t.Errorf("sold out pair: %+v, %d reservations", *milk.Stock, len(milk.Reservations))
		}
		known := map[string]string{}
		for _, user := range users {
			known[user.ID] = user.Token
		}
		for _, r := range milk.Reservations {
			token, ours := known[r.UserID]
			if !ours || r.Status != "ACTIVE" || r.Qty != 1 || !r.ExpiresAt.After(out.Inventory.TakenAt) {
				t.Errorf("reservation %+v", r)
				continue
			}
			// A repeat answers with the Customer's own Reservation.
			if got := Reserve(t, gw, token, "", reserveBody("s1", "milk", 1), http.StatusOK, ""); got.ReservationID != r.ID {
				t.Errorf("reservation of %s: audit says %s, the Customer was told %s", r.UserID, r.ID, got.ReservationID)
			}
		}
	})

	t.Run("the credential may come from a file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "database_url")
		if err := os.WriteFile(file, []byte(s.DatabaseURL+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := operatorCommand(t, s, "audit", "-pair", "s1/milk")
		cmd.Env = []string{"DATABASE_URL_FILE=" + file}
		if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), `"total_stocked":20`) {
			t.Errorf("%v: %s", err, out)
		}
	})

	t.Run("a wrong call prints no snapshot", func(t *testing.T) {
		for _, args := range [][]string{{}, {"-pair", "s1"}, {"-pair", "/milk"}, {"-pair", "s1/"}, {"-pair", "s1/milk", "extra"}} {
			out, err := runCommand(t, s, "audit", args...)
			if err == nil || strings.Contains(out, "taken_at") {
				t.Errorf("audit %v: want an error and no snapshot, got %v: %s", args, err, out)
			}
		}
	})
}

// TestAuditCheckout follows one purchase into every section of the snapshot.
func TestAuditCheckout(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	gw := StartCheckout(t, s, 1, "MOCK_PAYMENT_PROFILE=success").Gateways[0].URL
	users := EvalSetup(t, gw, "s1", "milk", 5, 2)
	bought := Reserve(t, gw, users[0].Token, "", reserveBody("s1", "milk", 2), http.StatusOK, "")
	Reserve(t, gw, users[1].Token, "", reserveBody("s1", "milk", 1), http.StatusOK, "")
	order := Checkout(t, gw, users[0].Token, "audit-1", checkoutBody(bought.ReservationID), http.StatusOK, "")
	Eventually(t, 20*time.Second, func() bool {
		return GetOrder(t, gw, users[0].Token, order.ID, http.StatusOK, "").OrderStatus == "CONFIRMED"
	})

	got := runAudit(t, s, "-pair", "s1/milk").Checkout
	if got.TakenAt.IsZero() || len(got.Orders) != 1 || len(got.Attempts) != 1 || len(got.Payments) != 1 || got.Refunds == nil || len(got.Refunds) != 0 {
		t.Fatalf("checkout section: %+v", got)
	}
	o, a, p := got.Orders[0], got.Attempts[0], got.Payments[0]
	if o.ID != order.ID || o.UserID != users[0].ID || o.ReservationID != bought.ReservationID || o.Status != "CONFIRMED" ||
		o.FulfillingID == nil || *o.FulfillingID != a.ID || o.Amount != 20000 || o.ConfirmedAt == nil {
		t.Errorf("order: %+v", o)
	}
	if a.OrderID != o.ID || a.PaymentStatus != "SUCCEEDED" || a.PaymentID != p.PaymentID || a.Deadline == nil {
		t.Errorf("attempt: %+v", a)
	}
	if p.AttemptID != a.ID || p.Amount != 20000 || p.Scenario != "success" || p.Status != "SUCCEEDED" {
		t.Errorf("payment: %+v", p)
	}
	if len(got.Inbox) > 1 || (len(got.Inbox) == 1 && (got.Inbox[0].PaymentID != p.PaymentID || got.Inbox[0].EventType != "payment.succeeded")) {
		t.Errorf("inbox: %+v", got.Inbox)
	}
	var types []string
	for _, e := range got.Events {
		if e.OrderID == o.ID {
			types = append(types, e.EventType)
		}
	}
	if !slices.Contains(types, "OrderConfirmed") || !slices.Contains(types, "OrderCreated") || len(types) != 2 {
		t.Errorf("events: %+v", got.Events)
	}
}
