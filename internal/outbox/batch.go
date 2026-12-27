package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/telemetry"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxShortString = 255      // Bytes in an AMQP routing key or property.
	maxBody        = 16 << 20 // RabbitMQ's default max_message_size.
)

var errUnknownOutcome = errors.New("broker did not confirm every event")

// batcher publishes batches over one channel. After an error the channel and
// its connection are done: a late confirmation must not reach a later batch.
type batcher struct {
	relay   *Relay
	store   *store
	broker  *amqp.Connection
	ch      *amqp.Channel
	returns chan amqp.Return
	closed  chan *amqp.Error
	// correlations of the claimed rows, for the lines about their failures.
	correlations map[uuid.UUID]string
}

// next publishes the next version of up to batchSize aggregates, records each
// result and returns how many were published.
func (b *batcher) next(ctx context.Context) (int, error) {
	// A shutdown lets the batch finish. The lease bounds all of it, so the relay
	// never acts on a claim that a successor may have recovered.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.relay.settings.lease)
	defer cancel()
	claim := uuid.New()
	rows, err := b.store.claim(ctx, claim)
	if err != nil || len(rows) == 0 {
		return 0, err
	}

	var valid []row
	b.correlations = make(map[uuid.UUID]string, len(rows))
	for _, r := range rows {
		b.correlations[r.EventID] = r.CorrelationID
		problem := invalidity(r)
		if problem == "" {
			valid = append(valid, r)
			continue
		}
		if err := b.reject(ctx, claim, []uuid.UUID{r.EventID}, problem, true); err != nil {
			return 0, err
		}
		b.count(ctx, "invalid", 1)
	}
	if len(valid) == 0 {
		return 0, nil
	}
	out, brokerErr := b.exchange(ctx, valid)
	if dbErr := (*storeError)(nil); errors.As(brokerErr, &dbErr) {
		return 0, brokerErr
	}

	if err := b.store.markPublished(ctx, claim, out.published); err != nil {
		return 0, err
	}
	if err := b.reject(ctx, claim, out.nacked, "rejected by the broker", false); err != nil {
		return 0, err
	}
	if err := b.store.release(ctx, claim, out.returned, "no route from the exchange"); err != nil {
		return 0, err
	}
	if err := b.store.release(ctx, claim, out.unknown, "publication outcome unknown"); err != nil {
		return 0, err
	}
	b.count(ctx, "published", len(out.published))
	b.count(ctx, "nacked", len(out.nacked))
	b.count(ctx, "returned", len(out.returned))
	b.count(ctx, "unknown", len(out.unknown))
	return len(out.published), brokerErr
}

// invalidity explains why the broker or a consumer could never accept the row.
func invalidity(r row) string {
	switch {
	case !r.Agrees:
		return "envelope disagrees with the outbox row"
	case len(r.RoutingKey) == 0 || len(r.RoutingKey) > maxShortString:
		return "routing key must have 1 to 255 bytes"
	case len(r.Payload) > maxBody:
		return "envelope is larger than the broker accepts"
	}
	if err := events.Validate(r.Payload); err != nil {
		problem := err.Error()
		return strings.ToValidUTF8(problem[:min(len(problem), 500)], "")
	}
	return ""
}

type outcome struct {
	published, nacked, returned, unknown []uuid.UUID
}

// exchange sends the rows and sorts out the broker's answers. An error means
// that the broker, its routing or the relay's leadership failed, not one event.
func (b *batcher) exchange(ctx context.Context, rows []row) (outcome, error) {
	ctx, cancel := context.WithTimeout(ctx, b.relay.settings.confirmTimeout)
	defer cancel()
	// A write to a stalled broker has no timeout of its own. Left alone it could
	// complete, and the next publish start, after a successor took over.
	defer context.AfterFunc(ctx, func() { b.broker.CloseDeadline(time.Now()) })()

	if err := rabbitmq.RequireBindings(b.ch, b.relay.exchange); err != nil {
		return outcome{unknown: ids(rows)}, err
	}
	if err := b.store.stillLeading(ctx); err != nil {
		return outcome{}, err
	}
	out, err := b.send(ctx, rows)
	if len(out.nacked) == 0 {
		return out, err
	}
	// A NACK carries no reason. It counts against the event only if the broker's
	// routing is intact.
	if err == nil {
		if err = rabbitmq.Declare(b.broker); err != nil {
			err = fmt.Errorf("check topology after NACK: %w", err)
		}
	}
	if err != nil {
		out.unknown, out.nacked = append(out.unknown, out.nacked...), nil
	}
	return out, err
}

func ids(rows []row) []uuid.UUID {
	out := make([]uuid.UUID, len(rows))
	for i, r := range rows {
		out[i] = r.EventID
	}
	return out
}

// send publishes the rows until ctx's deadline and waits for confirmations.
func (b *batcher) send(ctx context.Context, rows []row) (outcome, error) {
	var out outcome
	var brokerErr error
	confirms := make([]*amqp.DeferredConfirmation, len(rows))
	spans := make([]trace.Span, len(rows))
	deadline, _ := ctx.Deadline()
	for i, r := range rows {
		// Compare the clock: after a pause, ctx's own timer may not have run yet.
		if !time.Now().Before(deadline) {
			break
		}
		correlationID := r.CorrelationID
		if len(correlationID) > maxShortString {
			correlationID = "" // The envelope still has it.
		}
		msg := amqp.Publishing{
			ContentType:   "application/json",
			DeliveryMode:  amqp.Persistent,
			MessageId:     r.EventID.String(),
			Type:          r.EventType,
			CorrelationId: correlationID,
			Body:          r.Payload,
		}
		spans[i] = rabbitmq.StartPublish(ctx, b.relay.exchange, &msg)
		var err error
		confirms[i], err = b.ch.PublishWithDeferredConfirm(b.relay.exchange, r.RoutingKey, true, false, msg)
		if err != nil {
			brokerErr = fmt.Errorf("publish: %w", err)
			break
		}
	}

	acked := make([]bool, len(rows))
	settled := make([]bool, len(rows))
	for i, confirm := range confirms {
		if confirm == nil {
			break
		}
		_, err := confirm.WaitContext(ctx)
		acked[i] = confirm.Acked()
		// The client also reports a NACK when the channel closes.
		settled[i] = acked[i] || (err == nil && !b.ch.IsClosed())
	}

	// The broker sends a return before that message's confirmation.
	returned := make(map[string]bool)
	for more := true; more; {
		select {
		case ret, ok := <-b.returns:
			if more = ok; ok {
				returned[ret.MessageId] = true
				brokerErr = fmt.Errorf("no route from %s for %s: %s", ret.Exchange, ret.RoutingKey, ret.ReplyText)
			}
		default:
			more = false
		}
	}
	for i, r := range rows {
		if spans[i] != nil {
			if returned[r.EventID.String()] || !settled[i] || !acked[i] {
				spans[i].SetStatus(codes.Error, "not published")
			}
			spans[i].End()
		}
		switch {
		case returned[r.EventID.String()]:
			out.returned = append(out.returned, r.EventID)
		case !settled[i]:
			out.unknown = append(out.unknown, r.EventID)
		case acked[i]:
			out.published = append(out.published, r.EventID)
		default:
			out.nacked = append(out.nacked, r.EventID)
		}
	}
	if brokerErr == nil && len(out.unknown) > 0 {
		brokerErr = errUnknownOutcome
		if b.ch.IsClosed() {
			brokerErr = b.closeReason()
		}
	}
	return out, brokerErr
}

func (b *batcher) closeReason() error {
	select {
	case err, ok := <-b.closed:
		if ok {
			return fmt.Errorf("channel closed: %w", err)
		}
	default:
	}
	return amqp.ErrClosed
}

// reject spends one attempt of each event.
func (b *batcher) reject(ctx context.Context, claim uuid.UUID, ids []uuid.UUID, reason string, permanent bool) error {
	failures, err := b.store.reject(ctx, claim, ids, reason, permanent)
	for _, f := range failures {
		level := slog.LevelWarn
		if f.Status == "DEAD_LETTER" {
			level = slog.LevelError
		}
		telemetry.Logger(telemetry.WithCorrelationID(ctx, b.correlations[f.EventID])).Log(ctx, level, "outbox event not published", "exchange", b.relay.exchange, "event_id", f.EventID.String(),
			"event_type", f.EventType, "status", f.Status, "attempts", f.Attempts, "reason", reason)
	}
	return err
}

func (b *batcher) count(ctx context.Context, result string, n int) {
	if n > 0 {
		b.relay.results.Add(ctx, int64(n), metric.WithAttributes(
			attribute.String("exchange", b.relay.exchange), attribute.String("result", result)))
	}
}
