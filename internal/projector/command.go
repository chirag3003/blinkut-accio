package projector

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"
	"blinkut/internal/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Operator is what a projection command works with. It needs no Redis: stock
// cached from the replaced projection is recognised by its generation.
type Operator struct {
	Config config.Config
	Broker *rabbitmq.Client
	Pool   *pgxpool.Pool
}

// Command handles `<service> projection <action>` if it was requested. The
// owning service supplies the actions that its projection supports.
func Command(service string, actions map[string]func(context.Context, Operator) error) bool {
	if len(os.Args) < 2 || os.Args[1] != "projection" {
		return false
	}
	log := telemetry.NewLogger(os.Stderr, service)
	slog.SetDefault(log)
	var action func(context.Context, Operator) error
	if len(os.Args) == 3 {
		action = actions[os.Args[2]]
	}
	if action == nil {
		log.Error("unsupported projection command", "supported", slices.Sorted(maps.Keys(actions)))
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := operate(ctx, action)
	stop()
	if err != nil {
		log.Error("projection command failed", "action", os.Args[2], "error", err)
		os.Exit(1)
	}
	return true
}

func operate(ctx context.Context, action func(context.Context, Operator) error) error {
	dbURL, err := config.Secret("DATABASE_URL")
	if err != nil {
		return err
	}
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	brokerURL, err := config.Secret("RABBITMQ_URL")
	if err != nil {
		return err
	}
	if brokerURL == "" {
		return errors.New("RABBITMQ_URL is required")
	}
	o := Operator{Config: config.Config{DatabaseURL: dbURL, RabbitMQURL: brokerURL}}
	timeout, err := config.Duration("CONNECT_TIMEOUT", 5*time.Second)
	if err != nil {
		return err
	}
	if o.Broker, err = rabbitmq.New(o.Config.RabbitMQURL, timeout, timeout); err != nil {
		return err
	}
	connect, cancel := context.WithTimeout(ctx, timeout)
	o.Pool, err = postgres.Open(connect, o.Config.DatabaseURL, 1)
	cancel()
	if err != nil {
		return err
	}
	defer o.Pool.Close()
	return action(ctx, o)
}
