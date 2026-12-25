package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type inventoryClient struct {
	baseURL string
	secret  string
	http    *http.Client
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
	err *rejection
}

func (e *bindRejection) Error() string { return e.err.Error() }
func (e *bindRejection) Unwrap() error { return e.err }

func newInventoryClient(baseURL, secret string, timeout time.Duration) *inventoryClient {
	return &inventoryClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		secret:  secret,
		http:    &http.Client{Timeout: timeout},
	}
}

func (c *inventoryClient) closeIdleConnections() {
	c.http.CloseIdleConnections()
}

func (c *inventoryClient) command(ctx context.Context, resID uuid.UUID, action string, body any) (*http.Response, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/reservations/"+resID.String()+"/"+action, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	auth.SetInternalHeaders(req, "checkout", c.secret)
	if corrID := telemetry.CorrelationID(ctx); corrID != "" {
		req.Header.Set(telemetry.CorrelationHeader, corrID)
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	return c.http.Do(req)
}

func (c *inventoryClient) confirm(ctx context.Context, resID, orderID, attemptID uuid.UUID) error {
	resp, err := c.command(ctx, resID, "confirm", map[string]uuid.UUID{"order_id": orderID, "payment_attempt_id": attemptID})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		_, err := io.Copy(io.Discard, resp.Body)
		return err
	case http.StatusConflict:
		var body struct {
			Code string `json:"code"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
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
	return fmt.Errorf("inventory confirm returned %d", resp.StatusCode)
}

func (c *inventoryClient) bindReservation(ctx context.Context, resID, userID, orderID, attemptID uuid.UUID) (orderSnapshot, error) {
	resp, err := c.command(ctx, resID, "bind", bindInventoryRequest{
		UserID:           userID,
		OrderID:          orderID,
		PaymentAttemptID: attemptID,
	})
	if err != nil {
		return orderSnapshot{}, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return orderSnapshot{}, err
	}

	switch resp.StatusCode {
	case http.StatusOK:
		var out bindInventoryResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			return orderSnapshot{}, fmt.Errorf("decode inventory bind response: %w", err)
		}
		if out.StoreID == "" || out.ProductID == "" || out.ProductName == "" || out.Qty <= 0 || out.Currency != "INR" {
			return orderSnapshot{}, errors.New("incomplete inventory bind snapshot")
		}
		return orderSnapshot{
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
		}, nil
	case http.StatusNotFound:
		return orderSnapshot{}, &bindRejection{err: errReservationNotFound}
	case http.StatusBadRequest:
		return orderSnapshot{}, &bindRejection{err: errInvalidRequest}
	case http.StatusConflict:
		var body struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &body)
		switch body.Code {
		case "RESERVATION_EXPIRED":
			return orderSnapshot{}, &bindRejection{err: errReservationExpired}
		case "RESERVATION_RELEASED":
			return orderSnapshot{}, &bindRejection{err: errReservationReleased}
		default:
			return orderSnapshot{}, &bindRejection{err: errReservationConflict}
		}
	default:
		return orderSnapshot{}, fmt.Errorf("inventory bind returned %d", resp.StatusCode)
	}
}
