package service

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// observePools reports how each workload's connections are used.
func observePools(pools map[string]*pgxpool.Pool) error {
	meter := otel.Meter("blinkut")
	conns, err := meter.Int64ObservableGauge("db.pool.connections")
	if err != nil {
		return err
	}
	waits, err := meter.Int64ObservableCounter("db.pool.empty_acquires")
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for workload, pool := range pools {
			stat, name := pool.Stat(), attribute.String("pool", workload)
			for state, n := range map[string]int32{"used": stat.AcquiredConns(), "idle": stat.IdleConns(), "max": stat.MaxConns()} {
				o.ObserveInt64(conns, int64(n), metric.WithAttributes(name, attribute.String("state", state)))
			}
			o.ObserveInt64(waits, stat.EmptyAcquireCount(), metric.WithAttributes(name))
		}
		return nil
	}, conns, waits)
	return err
}
