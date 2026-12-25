// Package projector runs one leader-elected RabbitMQ stream consumer. The
// loop owns the subscription, stream offsets, leadership, the checkpoint,
// dead-letter quarantine and the ACK after commit: one transaction on the
// lock-owning connection carries the consumer's effects, the quarantined
// deliveries and the checkpoint, and nothing is acknowledged before it
// commits. The consumer owns only the per-event effect inside that
// transaction. A state projector may coalesce its effects to the latest
// version per key; a consumer of business effects must keep every event.
package projector

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Batch is one flush of deliveries for one projection.
type Batch interface {
	// Add folds one delivery into the batch and reports why it cannot be
	// applied. A non-empty reason quarantines the delivery's raw bytes
	// instead of applying it. Every accepted delivery reaches Apply, so a
	// consumer that must not coalesce keeps them all.
	Add(body []byte) (reason string)
	// Apply writes the batch's effects through tx, the same transaction
	// that carries the dead letters and the checkpoint.
	Apply(ctx context.Context, tx pgx.Tx) error
	// Observe records a committed batch: metrics, warnings, follow-up work.
	Observe(ctx context.Context)
}

// Settings are one consumer's batching and retry budgets. LoadSettings
// reads them from the environment; the flows' values are the defaults.
type Settings struct {
	BatchSize                                                            int
	Prefetch                                                             int
	FlushAfter, LeaderRetry, DBTimeout, PingInterval, RetryMin, RetryMax time.Duration
}

// LoadSettings reads <envPrefix>_PROJECTOR_{BATCH_SIZE, PREFETCH,
// FLUSH_INTERVAL, LEADER_RETRY, DB_TIMEOUT, PING_INTERVAL, RETRY_MIN,
// RETRY_MAX} from the environment.
func LoadSettings(envPrefix string) (Settings, error) {
	var s Settings
	var err error
	if s.BatchSize, err = config.PositiveInt(envPrefix+"_PROJECTOR_BATCH_SIZE", 100); err != nil {
		return s, err
	}
	if s.Prefetch, err = config.PositiveInt(envPrefix+"_PROJECTOR_PREFETCH", 500); err != nil {
		return s, err
	}
	for key, v := range map[string]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		envPrefix + "_PROJECTOR_FLUSH_INTERVAL": {&s.FlushAfter, 50 * time.Millisecond},
		envPrefix + "_PROJECTOR_LEADER_RETRY":   {&s.LeaderRetry, 2 * time.Second},
		envPrefix + "_PROJECTOR_DB_TIMEOUT":     {&s.DBTimeout, 5 * time.Second},
		envPrefix + "_PROJECTOR_PING_INTERVAL":  {&s.PingInterval, time.Second},
		envPrefix + "_PROJECTOR_RETRY_MIN":      {&s.RetryMin, 100 * time.Millisecond},
		envPrefix + "_PROJECTOR_RETRY_MAX":      {&s.RetryMax, 5 * time.Second},
	} {
		if *v.dst, err = config.Duration(key, v.fallback); err != nil {
			return s, err
		}
	}
	return s, nil
}

// Runner is one consumer's stream loop and its fight for leadership. Every
// replica runs one; the holder of the leader's advisory lock is active and
// the others stand by.
type Runner struct {
	name, label, stream, consumerName string
	checkpoints, deadLetters          string
	newBatch                          func() Batch
	broker                            *rabbitmq.Client
	leader                            *postgres.Leader
	settings                          Settings

	batchSizes       metric.Int64Histogram
	dbRetries        metric.Int64Counter
	quarantined      metric.Int64Counter
	activeProjectors metric.Int64UpDownCounter
}

// Options wire a Runner. Name prefixes its metric names; Label starts its
// log messages; Checkpoints and DeadLetters name the consumer's own
// schema-qualified tables; Leader carries the leader's application name and
// lock key.
type Options struct {
	Name, Label, Stream, ConsumerName string
	Checkpoints, DeadLetters          string
	NewBatch                          func() Batch
	Broker                            *rabbitmq.Client
	Leader                            *postgres.Leader
	Settings                          Settings
}

func New(o Options) (*Runner, error) {
	meter := otel.Meter("blinkut")
	batchSizes, err := meter.Int64Histogram(o.Name + ".projector.batch.size")
	if err != nil {
		return nil, err
	}
	dbRetries, err := meter.Int64Counter(o.Name + ".projector.retries")
	if err != nil {
		return nil, err
	}
	quarantined, err := meter.Int64Counter(o.Name + ".projector.dead_letters")
	if err != nil {
		return nil, err
	}
	active, err := meter.Int64UpDownCounter(o.Name + ".projector.active")
	if err != nil {
		return nil, err
	}
	return &Runner{
		name: o.Name, label: o.Label, stream: o.Stream, consumerName: o.ConsumerName,
		checkpoints: pgx.Identifier(strings.Split(o.Checkpoints, ".")).Sanitize(),
		deadLetters: pgx.Identifier(strings.Split(o.DeadLetters, ".")).Sanitize(),
		newBatch:    o.NewBatch, broker: o.Broker, leader: o.Leader, settings: o.Settings,
		batchSizes: batchSizes, dbRetries: dbRetries, quarantined: quarantined, activeProjectors: active,
	}, nil
}

// Run consumes until ctx ends, then commits the batch it has buffered.
func (r *Runner) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := r.leader.Run(ctx, func(db *pgx.Conn) error { return r.lead(ctx, db) }); err != nil && ctx.Err() == nil {
			slog.Error(r.label+" projector stopped, competing for leadership again", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(r.settings.LeaderRetry/2 + rand.N(r.settings.LeaderRetry)):
		}
	}
}

// lead consumes until ctx ends or the session holding the lock is lost.
func (r *Runner) lead(ctx context.Context, db *pgx.Conn) error {
	slog.Info(r.label + " projector active")
	r.activeProjectors.Add(ctx, 1)
	defer r.activeProjectors.Add(context.WithoutCancel(ctx), -1)

	leading, stepDown := context.WithCancelCause(ctx)
	defer stepDown(nil)
	r.broker.Run(leading, func(ctx context.Context, broker *amqp.Connection) error {
		return r.consume(ctx, broker, db, stepDown)
	})
	if ctx.Err() != nil {
		return nil
	}
	return context.Cause(leading)
}
