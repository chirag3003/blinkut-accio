package main

import (
	"context"
	"time"

	"blinkut/internal/telemetry"
	notificationdb "blinkut/services/notification/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type notificationMetrics struct {
	ingested         metric.Int64Counter
	deliveries       metric.Int64Counter
	deliveryDuration metric.Float64Histogram
}

func newMetrics() (*notificationMetrics, error) {
	meter := otel.Meter("blinkut")
	ingested, err := meter.Int64Counter("notification.ingested")
	if err != nil {
		return nil, err
	}
	deliveries, err := meter.Int64Counter("notification.deliveries")
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("notification.delivery.duration", metric.WithUnit("s"), telemetry.DurationBuckets)
	if err != nil {
		return nil, err
	}
	return &notificationMetrics{
		ingested:         ingested,
		deliveries:       deliveries,
		deliveryDuration: duration,
	}, nil
}

func (m *notificationMetrics) recordIngested(ctx context.Context, notificationType, result string) {
	if m == nil {
		return
	}
	m.ingested.Add(ctx, 1, metric.WithAttributes(
		attribute.String("notification_type", notificationType),
		attribute.String("result", result),
	))
}

func (m *notificationMetrics) recordDelivery(ctx context.Context, notificationType, channel, result string, duration time.Duration) {
	if m == nil {
		return
	}
	attrs := metric.WithAttributes(
		attribute.String("notification_type", notificationType),
		attribute.String("channel", channel),
		attribute.String("result", result),
	)
	m.deliveries.Add(ctx, 1, attrs)
	m.deliveryDuration.Record(ctx, duration.Seconds(), attrs)
}

// recordSuperseded counts a job that will not be sent. It may be the job of
// the event being ingested.
func (m *notificationMetrics) recordSuperseded(ctx context.Context, notificationType string) {
	if m == nil {
		return
	}
	m.deliveries.Add(ctx, 1, metric.WithAttributes(
		attribute.String("notification_type", notificationType),
		attribute.String("channel", defaultChannel),
		attribute.String("result", "superseded"),
	))
}

func pgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}

func pgNullableUUID(id *uuid.UUID) pgtype.UUID {
	if id == nil {
		return pgtype.UUID{}
	}
	return pgtype.UUID{Bytes: *id, Valid: true}
}

func pgText(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: true}
}

func pgNullableText(s *string) pgtype.Text {
	if s == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *s, Valid: true}
}

func pgTimestamptz(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t.UTC(), Valid: true}
}

func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(q *notificationdb.Queries) error) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if err := fn(notificationdb.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
