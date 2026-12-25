package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/telemetry"
	notificationdb "blinkut/services/notification/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const saveTimeout = 5 * time.Second

type deliveryWorker struct {
	pool     *pgxpool.Pool
	provider *mockProvider
	cfg      settings
	metrics  *notificationMetrics
}

func newDeliveryWorker(pool *pgxpool.Pool, provider *mockProvider, cfg settings, metrics *notificationMetrics) *deliveryWorker {
	return &deliveryWorker{pool: pool, provider: provider, cfg: cfg, metrics: metrics}
}

func backoff(base, capDur time.Duration, retries int32) time.Duration {
	delay := min(base, capDur)
	for ; retries > 0 && delay < capDur; retries-- {
		delay += min(delay, capDur-delay)
	}
	return delay + time.Duration(rand.Float64()*float64(min(delay/4, capDur-delay)))
}

func (w *deliveryWorker) run(ctx context.Context) {
	for ctx.Err() == nil {
		claimed, err := w.processBatch(ctx)
		if err != nil && ctx.Err() == nil {
			telemetry.Logger(ctx).Error("notification delivery scan failed", "error", err)
		}
		if ctx.Err() != nil {
			return
		}
		if claimed >= w.cfg.WorkerBatch {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(w.cfg.WorkerInterval):
		}
	}
}

func (w *deliveryWorker) processBatch(ctx context.Context) (int, error) {
	q := notificationdb.New(w.pool)
	total := 0
	for remaining := w.cfg.WorkerBatch; remaining > 0 && ctx.Err() == nil; {
		n := min(w.cfg.WorkerConcurrency, remaining)
		rows, err := q.ClaimJobs(ctx, notificationdb.ClaimJobsParams{
			Owner:       pgUUID(uuid.New()),
			Ttl:         w.cfg.Lease.Seconds(),
			MaxAttempts: int32(w.cfg.MaxAttempts),
			BatchSize:   int32(n),
		})
		if err != nil {
			return total, err
		}
		var wg sync.WaitGroup
		for _, row := range rows {
			wg.Go(func() { w.deliverOne(ctx, row) })
		}
		wg.Wait()
		total += len(rows)
		if len(rows) < n {
			break
		}
		remaining -= n
	}
	return total, nil
}

func (w *deliveryWorker) deliverOne(ctx context.Context, row notificationdb.ClaimJobsRow) {
	start := time.Now()
	var env events.Envelope
	var data events.OrderEventData
	decodeErr := json.Unmarshal(row.Payload, &env)
	if decodeErr == nil {
		decodeErr = json.Unmarshal(env.Data, &data)
	}
	corrID := env.CorrelationID
	logCtx := telemetry.WithCorrelationID(ctx, corrID)
	logCtx, span := otel.Tracer("blinkut").Start(logCtx, "notification.deliver")
	defer span.End()

	spanAttrs := []attribute.KeyValue{
		attribute.String("correlation_id", corrID),
		attribute.String("notification.type", row.NotificationType),
		attribute.String("notification.channel", row.Channel),
	}
	if env.CausationID != nil {
		spanAttrs = append(spanAttrs, attribute.String("causation_id", env.CausationID.String()))
	}
	span.SetAttributes(spanAttrs...)

	jobID := uuid.UUID(row.ID.Bytes)

	if decodeErr != nil {
		w.saveResult(logCtx, row, start, "DEAD_LETTER", "corrupt delivery payload", pgtype.Timestamptz{}, 0, false, uuid.Nil, span)
		return
	}

	sendCtx, cancelSend := context.WithTimeout(logCtx, w.cfg.DeliveryTimeout)
	defer cancelSend()

	superseded, err := w.recheck(sendCtx, row)
	if err != nil {
		// The lease expires and another scan tries again.
		if ctx.Err() == nil {
			telemetry.Logger(logCtx).Error("could not check notification eligibility",
				"notification_id", jobID.String(), "error", err)
		}
		return
	}

	// An obsolete job is not sent, nor is one whose final attempt's lease
	// expired. An earlier worker may have sent either before it could say so.
	exhausted := int(row.PreviousAttempts) >= w.cfg.MaxAttempts
	if superseded || exhausted {
		receipt, found, err := w.provider.lookup(sendCtx, jobID)
		if err != nil {
			return
		}
		if found {
			w.saveResult(logCtx, row, start, "DELIVERED", "", pgTimestamptz(receipt.DeliveredAt), 0, true, receipt.ProviderMessageID, span)
			return
		}
		status, reason := "DEAD_LETTER", "delivery lease expired"
		if superseded {
			status, reason = "SUPERSEDED", ""
		}
		w.saveResult(logCtx, row, start, status, reason, pgtype.Timestamptz{}, 0, false, uuid.Nil, span)
		return
	}

	msg, err := renderNotification(row.NotificationType, data, time.Now())
	if err != nil {
		w.saveResult(logCtx, row, start, "DEAD_LETTER", err.Error(), pgtype.Timestamptz{}, 0, false, uuid.Nil, span)
		return
	}

	receipt, err := w.provider.send(sendCtx, deliveryRequest{
		NotificationID:   jobID,
		UserID:           row.UserID.Bytes,
		Channel:          row.Channel,
		NotificationType: row.NotificationType,
		Message:          msg,
		Attempt:          row.AttemptCount,
	})
	if err == nil {
		w.saveResult(logCtx, row, start, "DELIVERED", "", pgTimestamptz(receipt.DeliveredAt), 0, receipt.Deduplicated, receipt.ProviderMessageID, span)
		return
	}
	// Do not record a failure when the worker is shutting down gracefully.
	if ctx.Err() != nil {
		return
	}

	reason := truncateError(err.Error())
	if isPermanentError(err) || int(row.AttemptCount) >= w.cfg.MaxAttempts {
		w.saveResult(logCtx, row, start, "DEAD_LETTER", reason, pgtype.Timestamptz{}, 0, false, uuid.Nil, span)
		return
	}
	delay := backoff(w.cfg.RetryBase, w.cfg.RetryCap, row.AttemptCount-1)
	w.saveResult(logCtx, row, start, "FAILED", reason, pgtype.Timestamptz{}, delay, false, uuid.Nil, span)
}

// recheck reports whether the job became obsolete after it was claimed. It
// waits for a decision about the order that is being made right now.
func (w *deliveryWorker) recheck(ctx context.Context, row notificationdb.ClaimJobsRow) (superseded bool, err error) {
	err = withTx(ctx, w.pool, func(q *notificationdb.Queries) error {
		if err := q.LockOrderDecisions(ctx, row.OrderID); err != nil {
			return err
		}
		superseded, err = q.IsJobSuperseded(ctx, row.ID)
		return err
	})
	return superseded, err
}

func (w *deliveryWorker) saveResult(
	ctx context.Context,
	row notificationdb.ClaimJobsRow,
	start time.Time,
	status, reason string,
	deliveredAt pgtype.Timestamptz,
	delay time.Duration,
	deduplicated bool,
	providerMsgID uuid.UUID,
	span interface{ SetStatus(codes.Code, string) },
) {
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()

	var lastErr pgtype.Text
	if reason != "" {
		lastErr = pgText(reason)
	}
	// The store may answer SUPERSEDED instead of the outcome asked for.
	stored, err := notificationdb.New(w.pool).SaveDeliveryResult(saveCtx, notificationdb.SaveDeliveryResultParams{
		Status:      status,
		LastError:   lastErr,
		DeliveredAt: deliveredAt,
		Delay:       delay.Seconds(),
		ID:          row.ID,
		Owner:       row.LeaseOwner,
	})
	elapsed := time.Since(start)
	jobID := uuid.UUID(row.ID.Bytes).String()
	orderID := uuid.UUID(row.OrderID.Bytes).String()
	eventID := uuid.UUID(row.EventID.Bytes).String()

	if errors.Is(err, pgx.ErrNoRows) {
		w.metrics.recordDelivery(ctx, row.NotificationType, row.Channel, "lease_lost", elapsed)
		telemetry.Logger(ctx).Warn("notification lease lost",
			"notification_id", jobID, "order_id", orderID, "event_id", eventID,
			"attempted_status", status, "attempt_count", row.AttemptCount)
		return
	}
	if err != nil {
		telemetry.Logger(ctx).Error("could not record notification delivery result",
			"notification_id", jobID, "order_id", orderID, "error", err)
		return
	}

	switch stored {
	case "SUPERSEDED":
		w.metrics.recordDelivery(ctx, row.NotificationType, row.Channel, "superseded", elapsed)
		telemetry.Logger(ctx).Info("notification not delivered; superseded",
			"notification_id", jobID, "order_id", orderID, "event_id", eventID,
			"notification_type", row.NotificationType, "attempt_count", row.AttemptCount,
			"reason", reason)
	case "DELIVERED":
		result := "delivered"
		if deduplicated {
			result = "deduplicated"
		}
		w.metrics.recordDelivery(ctx, row.NotificationType, row.Channel, result, elapsed)
		telemetry.Logger(ctx).Info("notification delivered",
			"notification_id", jobID, "order_id", orderID, "event_id", eventID,
			"notification_type", row.NotificationType, "channel", row.Channel,
			"provider_message_id", providerMsgID.String(),
			"deduplicated", deduplicated, "attempt_count", row.AttemptCount)
	case "FAILED":
		w.metrics.recordDelivery(ctx, row.NotificationType, row.Channel, "retry", elapsed)
		telemetry.Logger(ctx).Warn("notification delivery failed",
			"notification_id", jobID, "order_id", orderID, "event_id", eventID,
			"notification_type", row.NotificationType, "channel", row.Channel,
			"attempt_count", row.AttemptCount, "retry_in", delay.String(), "reason", reason)
	case "DEAD_LETTER":
		span.SetStatus(codes.Error, reason)
		w.metrics.recordDelivery(ctx, row.NotificationType, row.Channel, "dead_letter", elapsed)
		telemetry.Logger(ctx).Error("notification dead-lettered",
			"notification_id", jobID, "order_id", orderID, "event_id", eventID,
			"notification_type", row.NotificationType, "channel", row.Channel,
			"attempt_count", row.AttemptCount, "reason", reason)
	}
}
