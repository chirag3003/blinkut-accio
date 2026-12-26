package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	notificationdb "blinkut/services/notification/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultChannel = "push"
	consumerName   = "notification"
	maxErrorLen    = 500
)

var notifiableEventTypes = map[string]bool{
	"OrderConfirmed":  true,
	"PaymentFailed":   true,
	"OrderExpired":    true,
	"OrderCancelled":  true,
	"RefundInitiated": true,
	"RefundCompleted": true,
}

func withTx(ctx context.Context, pool *pgxpool.Pool, fn func(*notificationdb.Queries) error) error {
	return postgres.WithTx(ctx, pool, func(tx pgx.Tx) error { return fn(notificationdb.New(tx)) })
}

type validationError struct {
	msg string
}

func (e *validationError) Error() string { return e.msg }

func validationErr(msg string) error { return &validationError{msg: msg} }

type parsedEvent struct {
	Envelope events.Envelope
	Data     events.OrderEventData
	Raw      []byte
}

type ingestResult struct {
	Created      bool
	Quarantined  bool
	JobID        uuid.UUID
	DeadLetterID uuid.UUID
	Superseded   []notificationdb.SupersedeJobsRow
	Reason       string
	Event        parsedEvent
	EventType    string
}

// parseOrderEvent validates a raw message against the v1 event schema and the
// notification consumer's contract.
func parseOrderEvent(raw []byte) (parsedEvent, error) {
	if err := events.Validate(raw); err != nil {
		return parsedEvent{}, validationErr(truncateError(err.Error()))
	}
	var env events.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return parsedEvent{}, validationErr("decode envelope: " + truncateError(err.Error()))
	}
	if env.Producer != "checkout" || env.AggregateType != "order" {
		return parsedEvent{}, validationErr(fmt.Sprintf("unsupported producer/aggregate %s/%s", env.Producer, env.AggregateType))
	}
	if !notifiableEventTypes[env.EventType] {
		return parsedEvent{}, validationErr(fmt.Sprintf("unsupported notification event type %q", env.EventType))
	}
	var data events.OrderEventData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return parsedEvent{}, validationErr("decode order data: " + truncateError(err.Error()))
	}
	var aggID string
	if err := json.Unmarshal(env.AggregateID, &aggID); err != nil || aggID != data.OrderID.String() {
		return parsedEvent{}, validationErr("aggregate_id does not match data.order_id")
	}
	if data.Amount != data.Qty*data.UnitPrice {
		return parsedEvent{}, validationErr("data.amount does not equal qty * unit_price")
	}
	return parsedEvent{
		Envelope: env,
		Data:     data,
		Raw:      append([]byte(nil), raw...),
	}, nil
}

// ingestMessage validates raw and either commits one unique delivery job or
// durably quarantines raw into notification.dead_letter_events. A non-nil error
// means PostgreSQL could not commit the decision and the caller must not ACK.
func ingestMessage(ctx context.Context, pool *pgxpool.Pool, raw []byte) (ingestResult, error) {
	ev, err := parseOrderEvent(raw)
	if err != nil {
		var ve *validationError
		if errors.As(err, &ve) {
			dlID, eventType, qErr := quarantineMessage(ctx, pool, raw, ve.Error())
			if qErr != nil {
				return ingestResult{}, qErr
			}
			return ingestResult{
				Quarantined:  true,
				DeadLetterID: dlID,
				Reason:       ve.Error(),
				EventType:    eventType,
			}, nil
		}
		return ingestResult{}, err
	}
	res := ingestResult{Event: ev, EventType: ev.Envelope.EventType}
	err = withTx(ctx, pool, func(q *notificationdb.Queries) error {
		var err error
		res.Created, res.JobID, res.Superseded, err = createDeliveryJob(ctx, q, ev)
		return err
	})
	if err != nil {
		return ingestResult{}, err
	}
	return res, nil
}

// createDeliveryJob inserts one job per (event_id, user_id, channel) and, in the
// caller's transaction, supersedes whatever the order's events now make stale:
// older jobs, or this one if it arrived late. Duplicate deliveries recognize the
// existing job and succeed.
func createDeliveryJob(ctx context.Context, q *notificationdb.Queries, ev parsedEvent) (bool, uuid.UUID, []notificationdb.SupersedeJobsRow, error) {
	jobID := uuid.New()
	orderID := postgres.UUID(ev.Data.OrderID)
	if err := q.LockOrderDecisions(ctx, orderID); err != nil {
		return false, uuid.Nil, nil, err
	}
	inserted, err := q.InsertDeliveryJob(ctx, notificationdb.InsertDeliveryJobParams{
		ID:               postgres.UUID(jobID),
		EventID:          postgres.UUID(ev.Envelope.EventID),
		UserID:           postgres.UUID(ev.Data.UserID),
		Channel:          defaultChannel,
		OrderID:          orderID,
		AggregateVersion: ev.Envelope.AggregateVersion,
		PaymentAttemptID: postgres.NullableUUID(ev.Data.PaymentAttemptID),
		RefundID:         postgres.NullableText(ev.Data.RefundID),
		NotificationType: ev.Envelope.EventType,
		Payload:          ev.Raw,
	})
	if err != nil {
		return false, uuid.Nil, nil, err
	}
	superseded, err := supersedeStale(ctx, q, orderID)
	return inserted == 1, jobID, superseded, err
}

// supersedeStale applies the supersession rules to every job of an order. Every
// job counts as evidence of its event, whatever became of its delivery. The
// caller holds the order's decision lock.
func supersedeStale(ctx context.Context, q *notificationdb.Queries, orderID pgtype.UUID) ([]notificationdb.SupersedeJobsRow, error) {
	jobs, err := q.ListOrderJobs(ctx, orderID)
	if err != nil {
		return nil, err
	}
	facts := make([]orderFact, len(jobs))
	for i, job := range jobs {
		facts[i] = orderFact{
			Type:      job.NotificationType,
			Version:   job.AggregateVersion,
			AttemptID: job.PaymentAttemptID.Bytes,
			RefundID:  job.RefundID.String,
		}
	}
	var stale []pgtype.UUID
	for i, job := range jobs {
		if job.SupersededAt.Valid {
			continue
		}
		if slices.ContainsFunc(facts, func(newer orderFact) bool { return supersedes(newer, facts[i]) }) {
			stale = append(stale, job.ID)
		}
	}
	if len(stale) == 0 {
		return nil, nil
	}
	return q.SupersedeJobs(ctx, stale)
}

// quarantineMessage stores an invalid message's exact raw bytes in
// notification.dead_letter_events so an operator can inspect and replay it.
func quarantineMessage(ctx context.Context, pool *pgxpool.Pool, raw []byte, reason string) (uuid.UUID, string, error) {
	var partial struct {
		EventID   string `json:"event_id"`
		EventType string `json:"event_type"`
	}
	_ = json.Unmarshal(raw, &partial)

	var eventID pgtype.UUID
	if parsed, err := uuid.Parse(partial.EventID); err == nil {
		eventID = postgres.UUID(parsed)
	}
	var eventType pgtype.Text
	if partial.EventType != "" {
		eventType = postgres.Text(partial.EventType)
	}
	dlID := uuid.New()
	payload := raw
	if payload == nil {
		payload = []byte{}
	}
	err := notificationdb.New(pool).InsertDeadLetterEvent(ctx, notificationdb.InsertDeadLetterEventParams{
		ID:           postgres.UUID(dlID),
		EventID:      eventID,
		EventType:    eventType,
		ConsumerName: consumerName,
		RawPayload:   payload,
		ErrorReason:  truncateError(reason),
	})
	if err != nil {
		return uuid.Nil, "", err
	}
	return dlID, partial.EventType, nil
}

func truncateError(s string) string {
	s = strings.ToValidUTF8(s, "")
	if len(s) > maxErrorLen {
		return strings.ToValidUTF8(s[:maxErrorLen], "")
	}
	return s
}
