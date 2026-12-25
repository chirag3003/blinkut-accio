// Package outbox publishes a service's committed outbox rows to its exchange,
// in version order per aggregate and at least once.
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Relay publishes one outbox table. Every replica runs one; the holder of the
// table's advisory lock is active and the others stand by.
type Relay struct {
	broker          *rabbitmq.Client
	leader          *postgres.Leader
	table, exchange string
	settings        settings
	results         metric.Int64Counter
}

// New prepares the relay from table, such as "inventory.outbox_events", to
// exchange. The table has the columns described in docs/flows/06, section 6.4.
func New(databaseURL string, broker *rabbitmq.Client, table, exchange string) (*Relay, error) {
	cfg, err := loadSettings()
	if err != nil {
		return nil, err
	}
	// Every relay names its own session and lock key after its table, so
	// operators and tests can tell one table's relay from another's.
	leader, err := postgres.NewLeader(databaseURL, "outbox-relay:"+table, "outbox-relay:"+table, cfg.lease, cfg.leaderRetry)
	if err != nil {
		return nil, err
	}
	results, err := otel.Meter("blinkut").Int64Counter("outbox.publications")
	if err != nil {
		return nil, err
	}
	return &Relay{broker: broker, leader: leader, table: table, exchange: exchange, settings: cfg, results: results}, nil
}

// Run publishes until ctx ends, then finishes the batch in flight.
func (r *Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := r.leader.Run(ctx, func(conn *pgx.Conn) error { return r.lead(ctx, conn) }); err != nil && ctx.Err() == nil {
			slog.Error("outbox relay stopped, competing for leadership again", "exchange", r.exchange, "error", err)
		}
		r.waitForTurn(ctx)
	}
}

// waitForTurn spreads out the attempts of several standbys.
func (r *Relay) waitForTurn(ctx context.Context) {
	sleep(ctx, r.settings.leaderRetry/2+rand.N(r.settings.leaderRetry))
}

// lead publishes until ctx ends or the database session is lost.
func (r *Relay) lead(ctx context.Context, conn *pgx.Conn) error {
	s := &store{conn: conn, table: pgx.Identifier(strings.Split(r.table, ".")).Sanitize(), settings: r.settings}
	slog.Info("outbox relay active", "exchange", r.exchange)

	leading, stepDown := context.WithCancelCause(ctx)
	defer stepDown(nil)
	r.broker.Run(leading, func(ctx context.Context, broker *amqp.Connection) error {
		err := r.publish(ctx, broker, s)
		if dbErr := (*storeError)(nil); errors.As(err, &dbErr) {
			stepDown(err)
		}
		return err
	})
	if ctx.Err() != nil {
		return nil
	}
	return context.Cause(leading)
}

// publish drains the outbox over one broker connection. Every error except a
// storeError means the broker or its routing failed; a new connection declares
// the topology again, which repairs the routing.
func (r *Relay) publish(ctx context.Context, broker *amqp.Connection, s *store) error {
	ch, err := broker.Channel()
	if err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return err
	}
	b := &batcher{
		relay: r, store: s, broker: broker, ch: ch,
		returns: ch.NotifyReturn(make(chan amqp.Return, r.settings.batchSize)),
		closed:  ch.NotifyClose(make(chan *amqp.Error, 1)),
	}
	idle := r.settings.pollMin
	for ctx.Err() == nil {
		if ch.IsClosed() {
			return b.closeReason()
		}
		if err := s.cleanUpIfDue(ctx); err != nil {
			return err
		}
		published, err := b.next(ctx)
		if err != nil {
			return err
		}
		if published > 0 {
			idle = r.settings.pollMin
			continue
		}
		sleep(ctx, idle)
		idle = min(idle*2, r.settings.pollMax)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
