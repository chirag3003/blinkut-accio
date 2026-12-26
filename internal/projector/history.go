package projector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrHistory means that the stream no longer holds events a projection needs.
var ErrHistory = errors.New("stream history is missing")

// subscribe reads the stream from an offset, "first" or "last". "last" starts
// at the beginning of the newest chunk, not at the newest event.
func (r *Runner) subscribe(broker *amqp.Connection, from any) (*amqp.Channel, <-chan amqp.Delivery, error) {
	ch, err := broker.Channel()
	if err != nil {
		return nil, nil, err
	}
	if err := ch.Qos(r.settings.Prefetch, 0, false); err != nil {
		return nil, nil, err
	}
	deliveries, err := ch.Consume(r.stream, "", false, false, false, false, amqp.Table{"x-stream-offset": from})
	return ch, deliveries, err
}

func (r *Runner) streamOffset(d amqp.Delivery) (int64, error) {
	offset, ok := d.Headers["x-stream-offset"].(int64)
	if !ok || offset < 0 {
		return 0, errors.New("missing or invalid " + r.stream + " offset")
	}
	return offset, nil
}

// probe returns the first offset delivered from "first" or "last" that is
// atLeast, or the highest one that arrives within HistoryTimeout. It reports
// false for a stream that delivers nothing. New events keep arriving, so only
// the whole read can be bounded, not the pause between two of them.
func (r *Runner) probe(ctx context.Context, broker *amqp.Connection, from string, atLeast int64) (offset int64, found bool, err error) {
	ch, deliveries, err := r.subscribe(broker, from)
	if err != nil {
		return 0, false, err
	}
	defer ch.Close()
	deadline := time.NewTimer(r.settings.HistoryTimeout)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		case <-deadline.C:
			return offset, found, nil
		case d, ok := <-deliveries:
			if !ok {
				return 0, false, errors.New(r.stream + " subscription closed")
			}
			if offset, err = r.streamOffset(d); err != nil {
				return 0, false, err
			}
			if found = true; offset >= atLeast {
				return offset, true, nil
			}
			if err := d.Ack(false); err != nil {
				return 0, false, err
			}
		}
	}
}

// checkGaps looks for events that retention removed before a slow consumer read
// them.
func (r *Runner) checkGaps(ctx context.Context, broker *amqp.Connection, db *pgx.Conn, checkpoint int64, batch []amqp.Delivery) error {
	offsets := make([]int64, len(batch))
	for i, d := range batch {
		var err error
		if offsets[i], err = r.streamOffset(d); err != nil {
			return err
		}
	}
	lost, oldest, err := removed(checkpoint, offsets, func() (int64, bool, error) {
		return r.probe(ctx, broker, "first", 0)
	})
	if err != nil || !lost {
		return err
	}
	return r.historyLost(ctx, db, checkpoint, oldest)
}

// removed reports whether events between the offsets read are gone. Offsets
// also skip numbers that never held an event, so a gap counts only if the
// stream, whose oldest retained offset is asked for, no longer reaches back
// to it.
func removed(checkpoint int64, offsets []int64, oldest func() (int64, bool, error)) (bool, int64, error) {
	last := checkpoint
	for _, offset := range offsets {
		if last >= 0 && offset > last+1 {
			first, found, err := oldest()
			return found && first > last+1, first, err
		}
		last = max(last, offset)
	}
	return false, 0, nil
}

// historyLost raises the alert that events after checkpoint are gone. A
// consumer that can be rebuilt pauses on every replica until an operator does
// so. One of business effects has no snapshot to recover from: it goes on with
// what the stream still has, and the owner reconciles the rest against the
// producer's durable records.
func (r *Runner) historyLost(ctx context.Context, db *pgx.Conn, checkpoint, found int64) error {
	slog.Error(r.label+" stream history lost", "stream", r.stream, "consumer", r.consumerName,
		"checkpoint", checkpoint, "found_offset", found, "paused", r.states != "")
	r.historyGaps.Add(ctx, 1)
	if r.states == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, r.settings.DBTimeout)
	defer cancel()
	// A rebuild that has already been requested keeps its own status.
	if err := r.checkState(ctx, db); err != nil {
		return err
	}
	if _, err := r.setState(ctx, db, statusHistoryLost); err != nil {
		return fmt.Errorf("record lost history: %w", err)
	}
	return errPaused
}
