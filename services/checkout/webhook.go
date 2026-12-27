package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	"blinkut/internal/webhook"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type paymentEvent struct {
	EventID          string    `json:"event_id"`
	EventType        string    `json:"event_type"`
	OrderID          string    `json:"order_id"`
	PaymentID        string    `json:"payment_id"`
	PaymentAttemptID string    `json:"payment_attempt_id"`
	Amount           int64     `json:"amount"`
	Currency         string    `json:"currency"`
	OccurredAt       time.Time `json:"occurred_at"`
	RefundID         string    `json:"-"` // Only a provider query names it.
}

func (e paymentEvent) valid() bool {
	switch e.EventType {
	case "payment.succeeded", "payment.failed", "refund.succeeded", "refund.failed":
	default:
		return false
	}
	for _, id := range []string{e.EventID, e.OrderID, e.PaymentID, e.PaymentAttemptID, e.Currency} {
		if id == "" || !service.Storable(id) {
			return false
		}
	}
	// A supplied but mismatched currency must be retained for investigation.
	return e.Amount >= 0 && !e.OccurredAt.IsZero()
}

func digest(secret []byte, stamp string, body []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(stamp + "."))
	mac.Write(body)
	return mac.Sum(nil)
}

func receiveWebhook(pool *pgxpool.Pool, timeout time.Duration, secret []byte) (fiber.Handler, error) {
	if len(secret) == 0 {
		return nil, errors.New("PAYMENT_WEBHOOK_SECRET is required")
	}
	q := checkoutdb.New(pool)
	return webhook.Check(func(c fiber.Ctx, sig webhook.Signature) error {
		body := c.BodyRaw()
		if !hmac.Equal(sig.Digest, digest(secret, sig.Timestamp, body)) {
			return c.SendStatus(401)
		}
		e := paymentEvent{Amount: -1}
		if !utf8.Valid(body) || json.Unmarshal(body, &e) != nil || !e.valid() {
			return c.SendStatus(400)
		}
		telemetry.Annotate(c.Context(), "event_id", e.EventID, "order_id", e.OrderID,
			"payment_id", e.PaymentID, "payment_attempt_id", e.PaymentAttemptID)
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()
		// One autocommitted statement: a concurrent duplicate waits for the
		// original insert to commit or roll back before it can be acknowledged.
		err := q.ReceiveWebhook(ctx, checkoutdb.ReceiveWebhookParams{
			EventID: e.EventID, EventType: e.EventType, OrderID: e.OrderID,
			PaymentID: e.PaymentID, PaymentAttemptID: e.PaymentAttemptID,
			Payload: body, CorrelationID: telemetry.CorrelationID(ctx),
		})
		if err != nil {
			return c.SendStatus(503)
		}
		return c.SendStatus(200)
	})
}
