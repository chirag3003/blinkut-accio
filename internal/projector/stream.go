package projector

import (
	"blinkut/internal/rabbitmq"
	"blinkut/internal/resilience"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// deadLetter is one delivery the consumer cannot apply. The loop stores its
// raw bytes with the reason in the same transaction as the batch.
type deadLetter struct {
	offset int64
	body   []byte
	reason string
}

// consume runs one stream subscription on the lock-owning connection. It
// returns when the delivery channel closes, the session fails or ctx ends.
func (r *Runner) consume(ctx context.Context, broker *amqp.Connection, db *pgx.Conn, stepDown context.CancelCauseFunc) error {
	if err := r.checkState(ctx, db); err != nil {
		stepDown(err)
		return err
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.settings.DBTimeout)
	checkpoint, err := r.loadCheckpoint(queryCtx, db)
	cancel()
	if err != nil {
		stepDown(err)
		return err
	}
	var offset any = "first"
	if checkpoint >= 0 {
		// Read the last handled event again. While the stream still has it,
		// nothing after it is gone, however many offsets are skipped.
		offset = checkpoint
	}
	resumed, verified := checkpoint, false
	ch, err := broker.Channel()
	if err != nil {
		return err
	}
	if err := ch.Qos(r.settings.Prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(r.stream, r.consumerName, false, false, false, false,
		amqp.Table{"x-stream-offset": offset})
	if err != nil {
		return err
	}
	ping := time.NewTicker(r.settings.PingInterval)
	defer ping.Stop()
	silence := time.NewTicker(r.settings.HistoryTimeout)
	defer silence.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case <-ping.C:
			if err := r.checkState(ctx, db); err != nil {
				stepDown(err)
				return err
			}
		case <-silence.C:
			if verified || resumed < 0 {
				continue
			}
			// A stream that was lost and declared again ends before the
			// checkpoint, and delivers nothing until it has grown past it.
			tail, found, err := r.probe(ctx, broker, "last", resumed)
			if err != nil {
				return err
			}
			if found && tail < resumed {
				err := r.historyLost(ctx, db, resumed, tail)
				if err == nil {
					err = r.dropCheckpoint(ctx, db)
				}
				if err != nil {
					stepDown(err)
					return err
				}
				return errors.New(r.stream + " was declared again, reading it from the start")
			}
		case first, ok := <-deliveries:
			if !ok {
				return errors.New(r.stream + " subscription closed")
			}
			if !verified {
				offset, err := r.streamOffset(first)
				if err != nil {
					return err
				}
				if offset > resumed+1 {
					if err := r.historyLost(ctx, db, resumed, offset); err != nil {
						stepDown(err)
						return err
					}
				}
				verified = offset >= resumed
				if offset <= resumed {
					if err := first.Ack(false); err != nil {
						return err
					}
					continue
				}
			}
			batch := r.collect(ctx, first, deliveries)
			if err := r.checkGaps(ctx, broker, db, checkpoint, batch); err != nil {
				if errors.Is(err, errPaused) || db.IsClosed() {
					stepDown(err)
				}
				return err
			}
			next, err := r.flush(ctx, db, checkpoint, batch)
			if err != nil {
				if db.IsClosed() {
					stepDown(err)
				}
				return err
			}
			checkpoint = next
		}
	}
	return nil
}

// collect fills one batch: batchSize deliveries or flushAfter from its first
// buffered delivery, whichever comes first. The timer never restarts.
func (r *Runner) collect(ctx context.Context, first amqp.Delivery, deliveries <-chan amqp.Delivery) []amqp.Delivery {
	batch := make([]amqp.Delivery, 0, r.settings.BatchSize)
	batch = append(batch, first)
	timer := time.NewTimer(r.settings.FlushAfter)
	defer timer.Stop()
	for len(batch) < r.settings.BatchSize && ctx.Err() == nil {
		select {
		case <-timer.C:
			return batch
		default:
		}
		select {
		case <-ctx.Done():
			return batch
		case <-timer.C:
			return batch
		case d, ok := <-deliveries:
			if !ok {
				return batch
			}
			batch = append(batch, d)
		}
	}
	return batch
}

// flush folds one collected batch, commits it and acknowledges it. It
// returns the new checkpoint: the last fully handled offset, duplicates and
// quarantined events included.
func (r *Runner) flush(ctx context.Context, db *pgx.Conn, checkpoint int64, deliveries []amqp.Delivery) (int64, error) {
	b := r.newBatch()
	end := checkpoint
	var letters []deadLetter
	// Each delivery's span lasts until the batch that holds it is committed.
	var spans []trace.Span
	defer func() {
		for _, span := range spans {
			span.End()
		}
	}()
	for _, d := range deliveries {
		offset, err := r.streamOffset(d)
		if err != nil {
			return checkpoint, err
		}
		if offset <= checkpoint {
			continue // The broker can resume from an earlier chunk.
		}
		if offset <= end {
			return checkpoint, errors.New(r.stream + " offsets are out of order")
		}
		end = offset
		_, span := rabbitmq.StartConsume(ctx, "process "+r.stream, d)
		spans = append(spans, span)
		if reason := b.Add(d.Body); reason != "" {
			span.SetStatus(codes.Error, "quarantined")
			letters = append(letters, deadLetter{offset: offset, body: d.Body, reason: reason})
		}
	}
	r.batchSizes.Record(ctx, int64(len(deliveries)))
	if end > checkpoint {
		if err := r.persist(ctx, db, b, letters, end); err != nil {
			for _, span := range spans {
				span.SetStatus(codes.Error, "not committed")
			}
			return checkpoint, err
		}
	}
	// The channel belongs to this subscription, so a cumulative ACK covers
	// exactly the deliveries already committed on it.
	return end, deliveries[len(deliveries)-1].Ack(true)
}

// persist commits the batch, retrying a failure for as long as the session
// lasts. Nothing later is processed before this batch is committed.
func (r *Runner) persist(ctx context.Context, db *pgx.Conn, b Batch, letters []deadLetter, end int64) error {
	for retries := int32(0); ; retries++ {
		// A shutdown lets this attempt finish, but starts no further one.
		attempt, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.settings.DBTimeout)
		err := r.commit(attempt, db, b, letters, end)
		cancel()
		if err == nil {
			r.quarantined.Add(ctx, int64(len(letters)))
			b.Observe(ctx)
			return nil
		}
		slog.Error(r.label+" projection paused after database failure", "error", err)
		r.dbRetries.Add(ctx, 1)
		if db.IsClosed() {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(resilience.Backoff(r.settings.RetryMin, r.settings.RetryMax, retries)):
		}
	}
}
