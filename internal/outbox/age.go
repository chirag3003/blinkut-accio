package outbox

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"blinkut/internal/config"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// AgeGauge reports how long the oldest unpublished event of an outbox table has
// waited, 0 if none does. Every replica samples the whole table, whether or not
// it leads the relay, so a stalled relay still shows.
type AgeGauge struct {
	pool              *pgxpool.Pool
	query             string
	interval, timeout time.Duration
	gauge             metric.Float64Gauge
}

// NewAgeGauge names the gauge after the table's schema:
// <schema>.outbox.oldest_unpublished_age.
func NewAgeGauge(pool *pgxpool.Pool, table string) (*AgeGauge, error) {
	schema, _, _ := strings.Cut(table, ".")
	g := &AgeGauge{pool: pool, query: `SELECT COALESCE(greatest(extract(epoch FROM now() - min(created_at)), 0), 0)::float8
		FROM ` + pgx.Identifier(strings.Split(table, ".")).Sanitize() + ` WHERE status <> 'PUBLISHED'`}
	var err error
	if g.interval, err = config.Duration("OUTBOX_AGE_INTERVAL", 5*time.Second); err != nil {
		return nil, err
	}
	if g.timeout, err = config.Duration("OUTBOX_AGE_TIMEOUT", 2*time.Second); err != nil {
		return nil, err
	}
	g.gauge, err = otel.Meter("blinkut").Float64Gauge(schema+".outbox.oldest_unpublished_age", metric.WithUnit("s"))
	return g, err
}

// Run samples until ctx ends.
func (g *AgeGauge) Run(ctx context.Context) {
	tick := time.NewTicker(g.interval)
	defer tick.Stop()
	for {
		if err := g.sample(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("outbox age could not be read", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (g *AgeGauge) sample(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	var age float64
	if err := g.pool.QueryRow(ctx, g.query).Scan(&age); err != nil {
		return err
	}
	g.gauge.Record(ctx, age)
	return nil
}
