// Package service owns process startup and shutdown. Workers belong to the
// Resources, which outlive every handler and end before the clients are closed.
package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/redis"
	"blinkut/internal/telemetry"

	fiberlog "github.com/gofiber/fiber/v3/log"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

// Resources are a service's clients and the lifetime of its workers.
type Resources struct {
	Config   config.Config
	Pools    map[string]*pgxpool.Pool
	Redis    *goredis.Client
	RabbitMQ *rabbitmq.Client

	init     sync.Once
	ctx      context.Context
	cancel   context.CancelFunc
	workers  sync.WaitGroup
	cleanups []func()
	// What GET /readyz checks; see Require and Report.
	requirements [][]Probe
	partial      []Probe
}

// Context ends when the workers must stop: after the run has returned, and so
// after the last handler, whether it ended by a signal or an error.
func (r *Resources) Context() context.Context {
	r.init.Do(func() { r.ctx, r.cancel = context.WithCancel(context.Background()) })
	return r.ctx
}

// Go runs a worker, which must return once its context ends. The clients stay
// open until it has.
func (r *Resources) Go(worker func(context.Context)) {
	ctx := r.Context()
	r.workers.Go(func() { worker(ctx) })
}

// OnStop adds a cleanup that runs after every worker has returned.
func (r *Resources) OnStop(cleanup func()) { r.cleanups = append(r.cleanups, cleanup) }

// Stop ends the workers, waits for them and cleans up.
func (r *Resources) Stop() {
	r.Context()
	r.cancel()
	r.workers.Wait()
	for _, cleanup := range r.cleanups {
		cleanup()
	}
}

type Run func(context.Context, *Resources) error

func Main(name string, run Run) {
	slog.SetDefault(telemetry.NewLogger(os.Stdout, name))
	// Fiber keeps a logger of its own. The standard one already follows slog.
	fiberlog.SetOutput(slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn).Writer())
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
	defer r.Stop() // Before the clients above are closed.
	return run(ctx, r)
}
