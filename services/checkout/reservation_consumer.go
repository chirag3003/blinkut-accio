package main

import (
	"context"
	"encoding/json"

	"blinkut/internal/config"
	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/projector"
	"blinkut/internal/rabbitmq"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"
)

const reservationConsumerName = "checkout-reservations"

// newReservationConsumer closes orders whose reservation ended, from
// inventory.stream. Every replica runs one; the leader consumes, with its own
// checkpoint. Each event is a business effect, so none is coalesced.
func newReservationConsumer(cfg config.Config, broker *rabbitmq.Client, contradictions metric.Int64Counter) (*projector.Runner, error) {
	settings, err := projector.LoadSettings("CHECKOUT")
	if err != nil {
		return nil, err
	}
	leader, err := postgres.NewLeader(cfg.DatabaseURL, "checkout-reservations",
		reservationConsumerName+":"+rabbitmq.InventoryStream, settings.DBTimeout, settings.LeaderRetry)
	if err != nil {
		return nil, err
	}
	return projector.New(projector.Options{
		Name: "checkout", Label: "checkout reservation", Stream: rabbitmq.InventoryStream,
		ConsumerName: reservationConsumerName, Checkpoints: "checkout.consumer_checkpoints",
		DeadLetters: "checkout.dead_letter_events",
		NewBatch:    func() projector.Batch { return &reservationBatch{contradictions: contradictions} },
		Broker:      broker, Leader: leader, Settings: settings,
	})
}

type reservationBatch struct {
	ends           []reservationEnd
	contradicted   []contradiction
	contradictions metric.Int64Counter
}

// contradiction is an end reported for a confirmed order.
type contradiction struct {
	reservationEnd
	orderID uuid.UUID
}

// Add keeps every event that ends a reservation, in stream order. Other valid
// events, StockAdjusted among them, only advance the checkpoint.
func (b *reservationBatch) Add(body []byte) (reason string) {
	var env events.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return "invalid event envelope"
	}
	if env.SchemaVersion != events.SchemaVersion {
		return "unsupported schema version"
	}
	if err := events.Validate(body); err != nil {
		return "event does not match schema"
	}
	if env.Producer != "inventory" {
		return "unexpected producer for inventory stream"
	}
	if env.EventType != reservationExpired && env.EventType != reservationReleased {
		return ""
	}
	var data struct {
		ReservationID uuid.UUID `json:"reservation_id"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return "invalid reservation ID"
	}
	b.ends = append(b.ends, reservationEnd{
		eventID: env.EventID, reservationID: data.ReservationID,
		eventType: env.EventType, correlationID: env.CorrelationID,
	})
	return ""
}

func (b *reservationBatch) Apply(ctx context.Context, tx pgx.Tx) error {
	q := checkoutdb.New(tx)
	b.contradicted = nil // A failed commit applies the batch again.
	for _, end := range b.ends {
		orderID, err := applyReservationEnd(end.context(ctx), q, end)
		if err != nil {
			return err
		}
		if orderID != uuid.Nil {
			b.contradicted = append(b.contradicted, contradiction{end, orderID})
		}
	}
	return nil
}

func (b *reservationBatch) Observe(ctx context.Context) {
	for _, c := range b.contradicted {
		flagContradiction(c.context(ctx), b.contradictions, c.orderID, c.eventType)
	}
}

func (e reservationEnd) context(ctx context.Context) context.Context {
	return jobContext(ctx, e.correlationID, "event_id", e.eventID, "reservation_id", e.reservationID)
}
