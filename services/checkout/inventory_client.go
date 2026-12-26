package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/resilience"
	"blinkut/internal/service"

	"github.com/google/uuid"
)

type inventoryClient struct {
	baseURL string
	http    *auth.InternalClient
	// One circuit each for binding, confirmation and release (Flow 07 §7.7).
	// An open one leaves the saga where it is, to be tried again.
	binding, confirmation, release *resilience.Breaker
}

type bindInventoryRequest struct {
	UserID           uuid.UUID `json:"user_id"`
	OrderID          uuid.UUID `json:"order_id"`
	PaymentAttemptID uuid.UUID `json:"payment_attempt_id"`
}

type bindInventoryResponse struct {
	ReservationID   uuid.UUID `json:"reservation_id"`
	StoreID         string    `json:"store_id"`
	ProductID       string    `json:"product_id"`
	ProductName     string    `json:"product_name"`
	Qty             int64     `json:"qty"`
	UnitPrice       int64     `json:"unit_price"`
	PriceVersion    int64     `json:"price_version"`
	Amount          int64     `json:"amount"`
	Currency        string    `json:"currency"`
	ExpiresAt       time.Time `json:"expires_at"`
	PaymentDeadline time.Time `json:"payment_deadline"`
}

// bindRejection wraps a definitive rejection returned by Inventory.
type bindRejection struct {
	err *service.Rejection
}

func (e *bindRejection) Error() string { return e.err.Error() }
func (e *bindRejection) Unwrap() error { return e.err }

func newInventoryClient(baseURL, secret string, timeout time.Duration) (*inventoryClient, error) {
	c := &inventoryClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    auth.NewInternalClient("checkout", secret, timeout),
	}
	var err error
	for circuit, breaker := range map[resilience.Circuit]**resilience.Breaker{
		resilience.CheckoutBind: &c.binding, resilience.CheckoutConfirm: &c.confirmation,
		resilience.CheckoutRelease: &c.release,
	} {
		if *breaker, err = resilience.NewBreaker(circuit); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// command sends one reservation command through its circuit. read turns the
// answer into the command's result; its error counts as that of the call.
func (c *inventoryClient) command(ctx context.Context, circuit *resilience.Breaker, resID uuid.UUID, action string, body any, read func(status int, raw []byte) error) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	url := c.baseURL + "/internal/reservations/" + resID.String() + "/" + action
	return circuit.Do(ctx, func() (int, error) {
		resp, err := c.http.Do(ctx, http.MethodPost, url, payload)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, read(resp.StatusCode, raw)
	})
}

func (c *inventoryClient) confirm(ctx context.Context, resID, orderID, attemptID uuid.UUID) error {
	body := map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID}
	return c.command(ctx, c.confirmation, resID, "confirm", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			return nil
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			if err := json.Unmarshal(raw, &body); err != nil {
				return err
			}
			switch body.Code {
			case "RESERVATION_EXPIRED":
				return errReservationExpired
			case "RESERVATION_RELEASED":
				return errReservationReleased
			case "RESERVATION_CONFLICT":
				return errReservationConflict
			}
		}
		return fmt.Errorf("inventory confirm returned %d", status)
	})
}

func (c *inventoryClient) bindReservation(ctx context.Context, resID, userID, orderID, attemptID uuid.UUID) (orderSnapshot, error) {
	var snap orderSnapshot
	body := bindInventoryRequest{UserID: userID, OrderID: orderID, PaymentAttemptID: attemptID}
	err := c.command(ctx, c.binding, resID, "bind", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			var out bindInventoryResponse
			if err := json.Unmarshal(raw, &out); err != nil {
				return fmt.Errorf("decode inventory bind response: %w", err)
			}
			if out.StoreID == "" || out.ProductID == "" || out.ProductName == "" || out.Qty <= 0 || out.Currency != "INR" {
				return errors.New("incomplete inventory bind snapshot")
			}
			snap = orderSnapshot{
				StoreID:              out.StoreID,
				ProductID:            out.ProductID,
				ProductName:          out.ProductName,
				Qty:                  out.Qty,
				UnitPrice:            out.UnitPrice,
				PriceVersion:         out.PriceVersion,
				Amount:               out.Amount,
				Currency:             out.Currency,
				ReservationExpiresAt: out.ExpiresAt.UTC(),
				PaymentDeadline:      out.PaymentDeadline.UTC(),
			}
			return nil
		case http.StatusNotFound:
			return &bindRejection{err: errReservationNotFound}
		case http.StatusBadRequest:
			return &bindRejection{err: service.ErrInvalidRequest}
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(raw, &body)
			switch body.Code {
			case "RESERVATION_EXPIRED":
				return &bindRejection{err: errReservationExpired}
			case "RESERVATION_RELEASED":
				return &bindRejection{err: errReservationReleased}
			default:
				return &bindRejection{err: errReservationConflict}
			}
		default:
			return fmt.Errorf("inventory bind returned %d", status)
		}
	})
	return snap, err
}

type failInventoryResult struct {
	Outcome   string    `json:"outcome"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (c *inventoryClient) failPayment(ctx context.Context, resID, orderID, attemptID uuid.UUID) (failInventoryResult, error) {
	var out failInventoryResult
	body := map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID}
	err := c.command(ctx, c.release, resID, "fail", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			if err := json.Unmarshal(raw, &out); err != nil {
				return fmt.Errorf("decode inventory fail response: %w", err)
			}
			if out.Outcome != "RESTORED" && out.Outcome != "EXPIRED" {
				return fmt.Errorf("unexpected inventory fail outcome %q", out.Outcome)
			}
			return nil
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(raw, &body)
			switch body.Code {
			case "RESERVATION_RELEASED":
				return errReservationReleased
			case "RESERVATION_CONFLICT":
				return errReservationConflict
			}
		case http.StatusNotFound:
			return errReservationNotFound
		}
		return fmt.Errorf("inventory fail returned %d", status)
	})
	if err != nil {
		return failInventoryResult{}, err
	}
	return out, nil
}

var errReservationNotDue = errors.New("reservation payment deadline not yet due")

func (c *inventoryClient) expirePayment(ctx context.Context, resID, orderID, attemptID uuid.UUID) error {
	body := map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID}
	return c.command(ctx, c.release, resID, "expire", body, func(status int, raw []byte) error {
		switch status {
		case http.StatusOK:
			return nil
		case http.StatusConflict:
			var body struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(raw, &body)
			switch body.Code {
			case "RESERVATION_NOT_DUE":
				return errReservationNotDue
			case "RESERVATION_RELEASED":
				return errReservationReleased
			case "RESERVATION_CONFLICT":
				return errReservationConflict
			}
		case http.StatusNotFound:
			return errReservationNotFound
		}
		return fmt.Errorf("inventory expire returned %d", status)
	})
}
