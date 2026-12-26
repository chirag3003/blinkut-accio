// Package service owns process startup and shutdown. Run returns after all
// handlers and workers have drained, before their clients are closed.
package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/redis"
	"blinkut/internal/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

type Resources struct {
	Config   config.Config
	Pools    map[string]*pgxpool.Pool
	Redis    *goredis.Client
	RabbitMQ *rabbitmq.Client
}

type Run func(context.Context, *Resources) error

func Main(name string, run Run) {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", name))
	if err := start(name, run); err != nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}
}

func start(name string, run Run) error {
	cfg, err := config.Load(name)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	shutdown, err := telemetry.Start(ctx, name, cfg.ShutdownTimeout)
	if err != nil {
		return err
	}
	defer shutdown()
	_, startup := otel.Tracer("blinkut").Start(ctx, "service.start")
	connect, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	r := &Resources{Config: cfg, Pools: make(map[string]*pgxpool.Pool)}
	for workload, max := range cfg.Pools {
		pool, err := postgres.Open(connect, cfg.DatabaseURL, max)
		if err != nil {
			return err
		}
		defer pool.Close()
		r.Pools[workload] = pool
	}
	if err := observePools(r.Pools); err != nil {
		return err
	}
	if cfg.RedisURL != "" {
		r.Redis, err = redis.New(cfg.RedisURL, cfg.RedisPoolSize)
		if err != nil {
			return err
		}
		defer r.Redis.Close()
		// Much of every service works without Redis, so it starts without it too.
		if err := r.Redis.Ping(connect).Err(); err != nil {
			slog.Warn("redis is unavailable, starting without it", "error", err)
		}
	}
	if cfg.RabbitMQURL != "" {
		r.RabbitMQ, err = rabbitmq.New(cfg.RabbitMQURL, cfg.ConnectTimeout, cfg.RabbitMQReconnectMax)
		if err != nil {
			return err
		}
	}
	startup.End()
	starts, err := otel.Meter("blinkut").Int64Counter("service.starts")
	if err != nil {
		return err
	}
	starts.Add(ctx, 1)
	return run(ctx, r)
}
