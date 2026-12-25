package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCart(t *testing.T) {
	sale := StartSale(t, NewStack(t), 1, "EXPIRY_SWEEP_INTERVAL=1h")
	gw := sale.Gateways[0].URL

	t.Run("shows only the customer's live reservations at their locked prices", func(t *testing.T) {
		users := EvalSetup(t, gw, "s1", "cart-active", 10, 2)
		owner, other := users[0], users[1]
		EvalSetup(t, gw, "s2", "cart-pending", 5, 1)
		EvalSetup(t, gw, "s1", "cart-overdue", 5, 1)
		EvalSetup(t, gw, "s1", "cart-overdue-payment", 5, 1)
		active := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-active", 3), 200, "")
		Reserve(t, gw, other.Token, "", reserveBody("s1", "cart-active", 1), 200, "")
		pending := Reserve(t, gw, owner.Token, "", reserveBody("s2", "cart-pending", 2), 200, "")
		overdue := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-overdue", 1), 200, "")
		overduePayment := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-overdue-payment", 1), 200, "")
		makePending(t, sale, pending.ReservationID, time.Hour)
		makeOverdue(t, sale, overdue.ReservationID)
		makePending(t, sale, overduePayment.ReservationID, -time.Second)
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.product_projection
			SET name = 'Renamed Product', image_url = '/new.webp', selling_price = 20000, version = 2
			WHERE product_id = 'cart-active'`); err != nil {
			t.Fatal(err)
		}

		before := time.Now()
		cart := getCart(t, gw, owner.Token)
		if cart.TotalItems != 2 || cart.TotalQuantity != 5 || cart.TotalAmount != 50000 || cart.Currency != "INR" ||
			cart.ServerTime.Before(before.Add(-time.Second)) || cart.ServerTime.After(time.Now().Add(time.Second)) ||
			len(cart.Items) != 2 {
			t.Fatalf("unexpected cart: %+v", cart)
		}
		items := make(map[string]cartTestItem)
		for _, item := range cart.Items {
			items[item.ReservationID] = item
		}
		line := items[active.ReservationID]
		if line.ProductID != "cart-active" || line.StoreID != "s1" || line.Name != "Renamed Product" ||
			line.ImageURL != "/new.webp" || line.Status != "ACTIVE" || line.Qty != 3 ||
			line.UnitPrice != 10000 || line.Subtotal != 30000 || line.PaymentDeadline != nil ||
			!line.ExpiresAt.After(cart.ServerTime) {
			t.Fatalf("unexpected active line: %+v", line)
		}
		line = items[pending.ReservationID]
		if line.ProductID != "cart-pending" || line.StoreID != "s2" || line.Status != "PAYMENT_PENDING" ||
			line.UnitPrice != 10000 || line.Subtotal != 20000 || line.PaymentDeadline == nil ||
			!line.PaymentDeadline.After(cart.ServerTime) || !line.ExpiresAt.Before(cart.ServerTime) {
			t.Fatalf("unexpected payment-pending line: %+v", line)
		}
		repeat := getCart(t, gw, owner.Token)
		for _, item := range repeat.Items {
			if !item.ExpiresAt.Equal(items[item.ReservationID].ExpiresAt) {
				t.Fatalf("cart read changed deadline: %+v", item)
			}
		}
		for product, seeded := range map[string]int64{"cart-overdue": 5, "cart-overdue-payment": 5} {
			if stock := CheckStock(t, sale.Pool, "s1", product, seeded); stock.Reserved != 1 || stock.Version != 2 {
				t.Fatalf("cart read changed %s stock: %+v", product, stock)
			}
		}
		makeOverdue(t, sale, active.ReservationID)
		makePending(t, sale, pending.ReservationID, -time.Second)
		if empty := getCart(t, gw, owner.Token); empty.Items == nil || len(empty.Items) != 0 ||
			empty.TotalItems != 0 || empty.TotalQuantity != 0 || empty.TotalAmount != 0 ||
			empty.Currency != "INR" || empty.ServerTime.IsZero() {
			t.Fatalf("want an empty cart with server time, got %+v", empty)
		}
		expectCartResponse(t, gw, "", http.MethodGet, "", "", 401, "UNAUTHORIZED")
	})

	t.Run("sets an absolute quantity and preserves the locked price and deadline", func(t *testing.T) {
		const product = "cart-edit"
		users := EvalSetup(t, gw, "s1", product, 8, 2)
		owner, other := users[0], users[1]
		id := Reserve(t, gw, owner.Token, "", reserveBody("s1", product, 5), 200, "").ReservationID
		expiresAt := getCart(t, gw, owner.Token).Items[0].ExpiresAt
		if _, err := sale.Pool.Exec(t.Context(), `UPDATE inventory.product_projection
			SET selling_price = 25000, version = 2 WHERE product_id = $1`, product); err != nil {
			t.Fatal(err)
		}
		patch := func(qty string, status int, code string) string {
			t.Helper()
			return expectCartResponse(t, gw, owner.Token, http.MethodPatch, id, `{"qty":`+qty+`}`, status, code)
		}
		wantLine := func(qty, subtotal int64) {
			t.Helper()
			cart := getCart(t, gw, owner.Token)
			if len(cart.Items) != 1 {
				t.Fatalf("want one reservation, got %+v", cart)
			}
			line := cart.Items[0]
			if line.ReservationID != id || line.Qty != qty || line.UnitPrice != 10000 ||
				line.Subtotal != subtotal || !line.ExpiresAt.Equal(expiresAt) {
				t.Fatalf("unexpected updated line: %+v", line)
			}
		}
		patch("5", 200, "")
		patch("9", 409, "INSUFFICIENT_STOCK")
		patch("0", 400, "INVALID_REQUEST")
		patch("null", 400, "INVALID_REQUEST")
		patch("1.5", 400, "INVALID_REQUEST")
		patch("9223372036854775808", 400, "INVALID_REQUEST")
		expectCartResponse(t, gw, other.Token, http.MethodPatch, id, `{"qty":1}`, 404, "RESERVATION_NOT_FOUND")
		expectCartResponse(t, gw, owner.Token, http.MethodPatch, uuid.NewString(), `{"qty":1}`, 404, "RESERVATION_NOT_FOUND")
		expectCartResponse(t, gw, "", http.MethodPatch, id, `{"qty":1}`, 401, "UNAUTHORIZED")
		wantLine(5, 50000)
		body := patch("8", 200, "")
		var updated cartTestItem
		if err := json.Unmarshal([]byte(body), &updated); err != nil || updated.ReservationID != id ||
			updated.Qty != 8 || updated.UnitPrice != 10000 || !updated.ExpiresAt.Equal(expiresAt) {
			t.Fatalf("unexpected patch response: %s (%v)", body, err)
		}
		patch("8", 200, "")
		wantLine(8, 80000)
		patch("5", 200, "")
		patch("3", 200, "")
		wantLine(3, 30000)
		if stock := CheckStock(t, sale.Pool, "s1", product, 8); stock.Available != 5 || stock.Reserved != 3 || stock.Version != 5 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
		events := StockEvents(t, sale.Pool, "s1", product)
		if len(events) != 5 {
			t.Fatalf("want five stock events, got %d", len(events))
		}
		for i, want := range []struct {
			reason           string
			delta, available int64
		}{{"QUANTITY_INCREASED", -3, 0}, {"QUANTITY_DECREASED", 3, 3}, {"QUANTITY_DECREASED", 2, 5}} {
			event := events[i+2]
			var data struct {
				ReservationID string `json:"reservation_id"`
				Reason        string `json:"reason"`
				Delta         int64  `json:"quantity_delta"`
				Available     int64  `json:"available_qty"`
			}
			if err := json.Unmarshal(event.Data, &data); err != nil || event.EventType != "StockAdjusted" ||
				event.AggregateVersion != int64(i+3) || data.ReservationID != id ||
				data.Reason != want.reason || data.Delta != want.delta || data.Available != want.available {
				t.Fatalf("unexpected adjustment: %s %s (%v)", event.EventType, event.Data, err)
			}
		}
	})

	t.Run("cancels an active reservation once and leaves payment-bound reservations alone", func(t *testing.T) {
		owner := EvalSetup(t, gw, "s1", "cart-cancel", 9, 1)[0]
		other := EvalSetup(t, gw, "s1", "cart-cancel-overdue", 9, 1)[0]
		EvalSetup(t, gw, "s1", "cart-cancel-pending", 9, 1)
		id := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-cancel", 3), 200, "").ReservationID
		overdue := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-cancel-overdue", 2), 200, "").ReservationID
		pending := Reserve(t, gw, owner.Token, "", reserveBody("s1", "cart-cancel-pending", 1), 200, "").ReservationID
		makeOverdue(t, sale, overdue)
		makePending(t, sale, pending, time.Hour)

		expectCartResponse(t, gw, "", http.MethodDelete, id, "", 401, "UNAUTHORIZED")
		expectCartResponse(t, gw, other.Token, http.MethodDelete, id, "", 404, "RESERVATION_NOT_FOUND")
		expectCartResponse(t, gw, owner.Token, http.MethodDelete, uuid.NewString(), "", 404, "RESERVATION_NOT_FOUND")
		expectCartResponse(t, gw, owner.Token, http.MethodDelete, pending, "", 409, "RESERVATION_CONFLICT")
		expectCartResponse(t, gw, owner.Token, http.MethodPatch, pending, `{"qty":2}`, 409, "RESERVATION_CONFLICT")
		for range 2 {
			expectCartResponse(t, gw, owner.Token, http.MethodDelete, id, "", 204, "")
			expectCartResponse(t, gw, owner.Token, http.MethodDelete, overdue, "", 204, "")
		}
		expectCartResponse(t, gw, owner.Token, http.MethodPatch, id, `{"qty":1}`, 409, "RESERVATION_RELEASED")
		if cart := getCart(t, gw, owner.Token); len(cart.Items) != 1 || cart.Items[0].ReservationID != pending {
			t.Fatalf("want just the pending line, got %+v", cart)
		}
		checkCartReturn(t, sale, "cart-cancel", id, "ReservationReleased", 3, 9)
		checkCartReturn(t, sale, "cart-cancel-overdue", overdue, "ReservationExpired", 2, 9)

		// Prepare a confirmed reservation without depending on the payment worker.
		if _, err := sale.Pool.Exec(t.Context(), `WITH confirmed AS (
				UPDATE inventory.reservations SET status = 'CONFIRMED' WHERE id = $1
				RETURNING store_id, product_id, qty
			)
			UPDATE inventory.stocks s SET reserved = s.reserved - c.qty, sold = s.sold + c.qty
			FROM confirmed c WHERE s.store_id = c.store_id AND s.product_id = c.product_id`, pending); err != nil {
			t.Fatal(err)
		}
		expectCartResponse(t, gw, owner.Token, http.MethodDelete, pending, "", 409, "RESERVATION_CONFLICT")
		expectCartResponse(t, gw, owner.Token, http.MethodPatch, pending, `{"qty":2}`, 409, "RESERVATION_CONFLICT")
		if cart := getCart(t, gw, owner.Token); len(cart.Items) != 0 {
			t.Fatalf("confirmed reservation is still in cart: %+v", cart)
		}
		if stock := CheckStock(t, sale.Pool, "s1", "cart-cancel-pending", 9); stock.Sold != 1 || stock.Available != 8 {
			t.Fatalf("unexpected stock: %+v", stock)
		}
	})
}

func checkCartReturn(t *testing.T, sale *Sale, product, id, eventType string, qty, seeded int64) {
	t.Helper()
	if stock := CheckStock(t, sale.Pool, "s1", product, seeded); stock.Available != seeded || stock.Reserved != 0 || stock.Version != 3 {
		t.Fatalf("unexpected stock: %+v", stock)
	}
	events := StockEvents(t, sale.Pool, "s1", product)
	if len(events) != 3 || events[2].EventType != eventType || events[2].AggregateVersion != 3 {
		t.Fatalf("want one %s after initialization and reserve, got %+v", eventType, events)
	}
	var data struct {
		ReservationID string `json:"reservation_id"`
		Qty           int64  `json:"qty"`
		Available     int64  `json:"available_qty"`
	}
	if err := json.Unmarshal(events[2].Data, &data); err != nil || data.ReservationID != id || data.Qty != qty || data.Available != seeded {
		t.Fatalf("unexpected terminal event: %s (%v)", events[2].Data, err)
	}
}

type cartTestItem struct {
	ReservationID   string     `json:"reservation_id"`
	ProductID       string     `json:"product_id"`
	StoreID         string     `json:"store_id"`
	Name            string     `json:"name"`
	ImageURL        string     `json:"image_url"`
	Status          string     `json:"status"`
	Qty             int64      `json:"qty"`
	UnitPrice       int64      `json:"unit_price"`
	Subtotal        int64      `json:"subtotal"`
	ExpiresAt       time.Time  `json:"expires_at"`
	PaymentDeadline *time.Time `json:"payment_deadline"`
}

type cartTestResponse struct {
	Items         []cartTestItem `json:"items"`
	TotalItems    int            `json:"total_items"`
	TotalQuantity int64          `json:"total_quantity"`
	TotalAmount   int64          `json:"total_amount"`
	Currency      string         `json:"currency"`
	ServerTime    time.Time      `json:"server_time"`
}

func getCart(t *testing.T, gw, token string) cartTestResponse {
	t.Helper()
	body := expectCartResponse(t, gw, token, http.MethodGet, "", "", 200, "")
	var out cartTestResponse
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func expectCartResponse(t *testing.T, gw, token, method, id, request string, status int, code string) string {
	t.Helper()
	out, err := tryCart(t.Context(), gw, token, method, id, request)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != status || out.Code != code || (status == 204 && out.Body != "") {
		t.Fatalf("%s cart %s: want %d %q, got %d %s", method, id, status, code, out.Status, out.Body)
	}
	return out.Body
}

func tryCart(ctx context.Context, gw, token, method, id, body string) (ReserveResult, error) {
	path := "/api/cart"
	if id != "" {
		path += "/reservations/" + id
	}
	req, err := http.NewRequestWithContext(ctx, method, gw+path, strings.NewReader(body))
	if err != nil {
		return ReserveResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := reserveClient.Do(req)
	if err != nil {
		return ReserveResult{}, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return ReserveResult{}, err
	}
	out := ReserveResult{Status: res.StatusCode, Body: string(raw)}
	json.Unmarshal(raw, &out)
	return out, nil
}
