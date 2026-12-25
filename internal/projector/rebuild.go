package projector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Staging collects a replacement for a whole projection. It lives in the
// rebuilding process, so an interrupted build leaves nothing behind.
type Staging interface {
	// Add folds one event as Batch.Add does: a strictly newer version wins,
	// also over what a snapshot loaded.
	Add(body []byte) (reason string)
	// Replace swaps every row of the projection for the staged ones through tx.
	// started is the database time at which this build began. It returns an
	// ErrHistory if the replayed events cannot have been all of them.
	Replace(ctx context.Context, tx pgx.Tx, started time.Time) error
}

// Rebuild says what a new projection is built from.
type Rebuild struct {
	// FromBaseline replays the stream from its very first event. Otherwise
	// Stage loads a snapshot, and only events that may be newer are replayed.
	FromBaseline bool
	Stage        func(context.Context) (Staging, error)
}

// Rebuild replaces the projection and its checkpoint in one transaction, while
// the consumer is paused on every replica (Flow 03 §3.15, Flow 06 §6.12). The
// projection keeps its rows until then, but is marked unhealthy, and stays so
// if this fails or dies. Running it again starts over.
func (r *Runner) Rebuild(ctx context.Context, pool *pgxpool.Pool, o Rebuild) error {
	if o.FromBaseline {
		// Refuse before touching a projection that may well be healthy.
		if err := r.broker.Do(ctx, r.requireBaseline); err != nil {
			return err
		}
	}
	// This session keeps other operators out. The projector's own lock cannot:
	// it is briefly free whenever the paused replicas check their state.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer func() {
		conn.Conn().Close(context.WithoutCancel(ctx))
		conn.Release()
	}()
	var alone bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`,
		"rebuild:"+r.consumerName+":"+r.stream).Scan(&alone); err != nil {
		return err
	}
	if !alone {
		return errors.New("this projection is already being rebuilt")
	}
	if _, err := r.setState(ctx, conn, statusRebuilding); err != nil {
		return err
	}
	slog.Info(r.label+" projection marked unhealthy, waiting for its projector to pause", "consumer", r.consumerName)

	waiting, stop := context.WithCancel(ctx)
	defer stop()
	timer := time.AfterFunc(r.settings.PauseTimeout, stop)
	locked := false
	err = r.leader.Run(waiting, func(db *pgx.Conn) error {
		timer.Stop()
		locked = true
		return r.build(ctx, db, o)
	})
	if !locked && ctx.Err() == nil && waiting.Err() != nil {
		return fmt.Errorf("the live projector did not pause within %s", r.settings.PauseTimeout)
	}
	return err
}

func (r *Runner) requireBaseline(ctx context.Context, broker *amqp.Connection) error {
	oldest, found, err := r.probe(ctx, broker, "first", 0)
	if err != nil {
		return err
	}
	if !found || oldest > 0 {
		return fmt.Errorf("%w: %s no longer starts with its first event", ErrHistory, r.stream)
	}
	return nil
}

// build tries until one attempt replaces the projection. Each starts from
// nothing. Replaying the same incomplete history again would not help.
func (r *Runner) build(ctx context.Context, db *pgx.Conn, o Rebuild) error {
	delay := r.settings.RetryMin
	for attempt := 1; ; attempt++ {
		err := r.broker.Do(ctx, func(ctx context.Context, broker *amqp.Connection) error {
			return r.buildOnce(ctx, broker, db, o)
		})
		if err == nil || ctx.Err() != nil || db.IsClosed() || attempt >= r.settings.RebuildAttempts ||
			(o.FromBaseline && errors.Is(err, ErrHistory)) {
			return err
		}
		slog.Warn(r.label+" projection build discarded, starting again", "attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay/2 + rand.N(delay/2+1)):
		}
		delay = min(delay*2, r.settings.RetryMax)
	}
}

func (r *Runner) buildOnce(ctx context.Context, broker *amqp.Connection, db *pgx.Conn, o Rebuild) error {
	var started time.Time
	if err := db.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&started); err != nil {
		return err
	}
	// Everything up to covered is in the snapshot: it was published, and so
	// committed by its producer, before the snapshot is taken.
	covered, previous := int64(-1), int64(-1)
	if o.FromBaseline {
		var err error
		if previous, err = r.loadCheckpoint(ctx, db); err != nil {
			return err
		}
	} else if offset, found, err := r.probe(ctx, broker, "last", 0); err != nil {
		return err
	} else if found {
		covered = offset
	}
	stage, err := o.Stage(ctx)
	if err != nil {
		return err
	}

	// Catch up with the stream as it is now. The live projector does the rest.
	target, found, err := r.probe(ctx, broker, "last", previous)
	if err != nil {
		return err
	}
	if target < max(covered, previous) {
		return fmt.Errorf("%w: %s ends at offset %d, before offset %d which was read earlier",
			ErrHistory, r.stream, target, max(covered, previous))
	}
	end := covered
	var letters []deadLetter
	if found && target > covered {
		if end, letters, err = r.replay(ctx, broker, stage, covered, target); err != nil {
			return err
		}
	}

	// Retention only removes the oldest events. If the first one that was
	// needed is still there now, none was missing at any time.
	oldest, found, err := r.probe(ctx, broker, "first", 0)
	if err != nil {
		return err
	}
	if (found && oldest > covered+1) || (!found && end >= 0) {
		return fmt.Errorf("%w: %s now starts at offset %d, after resume point %d", ErrHistory, r.stream, oldest, covered)
	}
	generation, err := r.swap(ctx, db, stage, started, letters, end)
	if err != nil {
		return err
	}
	slog.Info(r.label+" projection replaced", "consumer", r.consumerName, "resume_point", covered,
		"checkpoint", end, "quarantined", len(letters), "generation", generation)
	return nil
}

// replay stages the events after one offset through target and returns the
// offset of the last one.
func (r *Runner) replay(ctx context.Context, broker *amqp.Connection, stage Staging, after, target int64) (int64, []deadLetter, error) {
	var from any = "first"
	if after >= 0 {
		from = after + 1
	}
	ch, deliveries, err := r.subscribe(broker, from)
	if err != nil {
		return 0, nil, err
	}
	defer ch.Close()
	var letters []deadLetter
	unacknowledged := 0
	for end := after; end < target; {
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-time.After(r.settings.HistoryTimeout):
			return 0, nil, fmt.Errorf("%s stopped at offset %d of %d", r.stream, end, target)
		case d, ok := <-deliveries:
			if !ok {
				return 0, nil, errors.New(r.stream + " subscription closed")
			}
			offset, err := r.streamOffset(d)
			if err != nil {
				return 0, nil, err
			}
			if offset <= end {
				return 0, nil, errors.New(r.stream + " offsets are out of order")
			}
			end = offset
			if reason := stage.Add(d.Body); reason != "" {
				letters = append(letters, deadLetter{offset: offset, body: d.Body, reason: reason})
			}
			if unacknowledged++; unacknowledged >= max(1, r.settings.Prefetch/2) || end >= target {
				if err := d.Ack(true); err != nil {
					return 0, nil, err
				}
				unacknowledged = 0
			}
			if end >= target {
				return end, letters, nil
			}
		}
	}
	return after, letters, nil
}

// swap replaces rows, dead letters, checkpoint and state together. It runs on
// the lock-owning session, so it cannot commit once a projector took over.
func (r *Runner) swap(ctx context.Context, db *pgx.Conn, stage Staging, started time.Time, letters []deadLetter, end int64) (generation int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, r.settings.SwapTimeout)
	defer cancel()
	tx, err := db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	// The new rows include whatever earlier failures left out, except for the
	// events that this build could not read either. Letters come before rows,
	// the order in which a dead-letter replay locks them.
	if _, err := tx.Exec(ctx, `UPDATE `+r.deadLetters+` SET status = 'RESOLVED'
		WHERE consumer_name = $1 AND stream_name = $2 AND status = 'DEAD_LETTER'`, r.consumerName, r.stream); err != nil {
		return 0, err
	}
	for _, l := range letters {
		if err := r.quarantine(ctx, tx, l); err != nil {
			return 0, err
		}
	}
	if err := stage.Replace(ctx, tx, started); err != nil {
		return 0, err
	}
	// The checkpoint may move back: a stream that was lost starts at 0 again.
	if _, err := tx.Exec(ctx, `DELETE FROM `+r.checkpoints+`
		WHERE consumer_name = $1 AND stream_name = $2`, r.consumerName, r.stream); err != nil {
		return 0, err
	}
	if end >= 0 {
		if err := r.advanceCheckpoint(ctx, tx, end); err != nil {
			return 0, err
		}
	}
	if generation, err = r.setState(ctx, tx, statusReady); err != nil {
		return 0, err
	}
	return generation, tx.Commit(ctx)
}
