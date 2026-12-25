package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"blinkut/internal/rabbitmq"
	"blinkut/internal/telemetry"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

const (
	dbRetryMin    = 100 * time.Millisecond
	dbRetryMax    = 5 * time.Second
	ingestTimeout = 5 * time.Second
)

type ingestor struct {
	pool    *pgxpool.Pool
	broker  *rabbitmq.Client
	cfg     settings
	metrics *notificationMetrics
}

func newIngestor(pool *pgxpool.Pool, broker *rabbitmq.Client, cfg settings, metrics *notificationMetrics) *ingestor {
	return &ingestor{pool: pool, broker: broker, cfg: cfg, metrics: metrics}
}

func (i *ingestor) run(ctx context.Context) {
	i.broker.Run(ctx, i.consume)
}

func (i *ingestor) consume(ctx context.Context, conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := ch.Qos(i.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	tag := "notification-" + uuid.NewString()
	deliveries, err := ch.Consume(rabbitmq.NotificationQueue, tag, false, false, false, false, nil)
	if err != nil {
		return err
	}
	chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))
	slog.Info("notification consumer active", "queue", rabbitmq.NotificationQueue)
	for {
		select {
		case <-ctx.Done():
			_ = ch.Cancel(tag, false)
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("notification delivery channel closed")
			}
			if err := i.handleDelivery(ctx, d, chClosed); err != nil {
				return err
			}
		}
	}
}

// handleDelivery commits either a unique delivery job or a dead-letter record
// before acknowledging the AMQP delivery. If PostgreSQL is unavailable, it
// pauses consumption without ACK until the database recovers or the channel/ctx ends.
func (i *ingestor) handleDelivery(ctx context.Context, d amqp.Delivery, chClosed <-chan *amqp.Error) error {
	delay := dbRetryMin
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, ingestTimeout)
		res, err := ingestMessage(attemptCtx, i.pool, d.Body)
		cancel()
		if err == nil {
			i.recordIngest(ctx, d, res)
			return d.Ack(false)
		}
		if ctx.Err() != nil {
			return nil
		}
		slog.Error("notification ingestion paused; database unavailable",
			"error", err, "retry_in", delay.String())
		select {
		case <-ctx.Done():
			return nil
		case amqpErr := <-chClosed:
			if amqpErr != nil {
				return amqpErr
			}
			return amqp.ErrClosed
		case <-time.After(delay):
		}
		delay = min(delay*2, dbRetryMax)
	}
}

func (i *ingestor) recordIngest(ctx context.Context, d amqp.Delivery, res ingestResult) {
	corrID := d.CorrelationId
	if res.Event.Envelope.CorrelationID != "" {
		corrID = res.Event.Envelope.CorrelationID
	}
	ctx = telemetry.WithCorrelationID(ctx, corrID)
	ctx, span := otel.Tracer("blinkut").Start(ctx, "notification.ingest")
	defer span.End()

	if res.Quarantined {
		kind := res.EventType
		if kind == "" {
			kind = "unknown"
		}
		span.SetAttributes(
			attribute.String("correlation_id", corrID),
			attribute.String("notification.result", "dead_letter"),
		)
		i.metrics.recordIngested(ctx, kind, "dead_letter")
		telemetry.Logger(ctx).Warn("notification message quarantined",
			"dead_letter_id", res.DeadLetterID.String(),
			"event_type", kind,
			"reason", res.Reason)
		return
	}

	for _, job := range res.Superseded {
		i.metrics.recordSuperseded(ctx, job.NotificationType)
		telemetry.Logger(ctx).Info("notification superseded",
			"notification_id", uuid.UUID(job.ID.Bytes).String(),
			"order_id", res.Event.Data.OrderID.String(),
			"notification_type", job.NotificationType,
			"superseding_event_id", res.Event.Envelope.EventID.String())
	}

	result := "duplicate"
	if res.Created {
		result = "created"
	}
	attrs := []attribute.KeyValue{
		attribute.String("correlation_id", corrID),
		attribute.String("notification.type", res.EventType),
		attribute.String("notification.result", result),
	}
	if res.Event.Envelope.CausationID != nil {
		attrs = append(attrs, attribute.String("causation_id", res.Event.Envelope.CausationID.String()))
	}
	span.SetAttributes(attrs...)
	i.metrics.recordIngested(ctx, res.EventType, result)
	telemetry.Logger(ctx).Info("notification event ingested",
		"event_id", res.Event.Envelope.EventID.String(),
		"order_id", res.Event.Data.OrderID.String(),
		"notification_type", res.EventType,
		"channel", defaultChannel,
		"result", result)
}
