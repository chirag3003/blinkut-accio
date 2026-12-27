// Package dlq implements the operator subcommand shared by the owning service
// binaries. The command opens only PostgreSQL and does not start workers.
package dlq

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Run handles the dlq subcommand if requested. Sources are selected by the
// owning binary; CLI arguments never select a table or a SQL identifier.
func Run(service string, sources map[string]Source) bool {
	if len(os.Args) < 2 || os.Args[1] != "dlq" {
		return false
	}
	slog.SetDefault(telemetry.NewLogger(os.Stderr, service))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, service, sources, os.Args[2:])
	stop()
	if err != nil {
		slog.Error("dead-letter command failed", "error", err)
		os.Exit(1)
	}
	return true
}

func run(ctx context.Context, service string, sources map[string]Source, args []string) error {
	if len(args) == 0 {
		return errors.New("expected list, inspect, replay or replay-all")
	}
	action := args[0]
	switch action {
	case "list", "inspect", "replay", "replay-all":
	default:
		return errors.New("expected list, inspect, replay or replay-all")
	}
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	source := flags.String("source", "", "dead-letter source")
	id := flags.String("id", "", "failed row ID")
	if err := flags.Parse(args[1:]); err != nil {
		return errors.New("invalid command flags")
	}
	store, ok := sources[*source]
	if !ok {
		return errors.New("unsupported or missing source for " + service)
	}
	needsID := action == "inspect" || action == "replay"
	if flags.NArg() != 0 || needsID != (*id != "") {
		return errors.New("only inspect and replay require -id")
	}
	if needsID && store.key != EventText {
		parsed, err := uuid.Parse(*id)
		if err != nil {
			return errors.New("row ID must be a UUID")
		}
		*id = parsed.String()
	}
	batch, err := config.PositiveInt("DLQ_BATCH_SIZE", 100)
	if err != nil {
		return err
	}
	timeout, err := config.Duration("DLQ_DB_TIMEOUT", 5*time.Second)
	if err != nil {
		return err
	}
	url, err := config.Secret("DATABASE_URL")
	if err != nil {
		return err
	}
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	connectCtx, cancel := context.WithTimeout(ctx, timeout)
	pool, err := postgres.Open(connectCtx, url, 1)
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()
	log := telemetry.NewLogger(os.Stderr, service).With("source", *source)
	cmd := command{pool: pool, store: store, log: log, batch: batch, timeout: timeout}
	return cmd.execute(ctx, action, *id)
}

type command struct {
	pool    *pgxpool.Pool
	store   Source
	log     *slog.Logger
	batch   int
	timeout time.Duration
}

func (c command) execute(ctx context.Context, action, id string) error {
	if action == "inspect" {
		op, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		row, err := c.store.inspect(op, c.pool, id)
		if err != nil {
			return databaseError("inspect", err)
		}
		_, err = fmt.Fprintln(os.Stdout, string(row))
		return err
	}
	if action == "replay" {
		return errors.Join(c.replay(ctx, id), c.remaining(ctx))
	}

	var after *string
	var failures int
	for {
		op, cancel := context.WithTimeout(ctx, c.timeout)
		page, err := c.store.page(op, c.pool, after, c.batch)
		cancel()
		if err != nil {
			return databaseError("list", err)
		}
		for _, entry := range page {
			if action == "list" {
				if _, err := fmt.Fprintln(os.Stdout, string(entry.summary)); err != nil {
					return err
				}
			} else if err := c.replay(ctx, entry.id); err != nil {
				failures++
			}
		}
		if len(page) < c.batch {
			break
		}
		after = &page[len(page)-1].id
	}
	if action == "list" {
		return nil
	}
	err := c.remaining(ctx)
	if failures != 0 {
		return errors.Join(fmt.Errorf("%d replay attempts failed", failures), err)
	}
	return err
}

func (c command) replay(ctx context.Context, id string) error {
	log := c.log.With("id", id)
	log.Info("dead-letter replay attempted")
	op, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	outcome, records, err := c.store.replay(op, c.pool, id)
	ctx = restore(ctx, records...)
	if err != nil {
		err = databaseError("replay", err)
		log.ErrorContext(ctx, "dead-letter replay result", "outcome", "failed", "error", err)
		return err
	}
	log.InfoContext(ctx, "dead-letter replay result", "outcome", outcome)
	if outcome == "rejected" {
		return errors.New("consumer still rejects the record; inspect replay_history for the reason")
	}
	return nil
}

func (c command) remaining(ctx context.Context) error {
	op, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	count, err := c.store.remaining(op, c.pool)
	if err != nil {
		return databaseError("count remaining", err)
	}
	c.log.Info("dead letters remaining", "count", count)
	return nil
}

// PostgreSQL error detail can contain stored values. Report the SQLSTATE
// without logging a row, payload or credentials.
func databaseError(operation string, err error) error {
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr):
		return fmt.Errorf("%s: PostgreSQL SQLSTATE %s", operation, pgErr.Code)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", operation, err)
	case errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("%s: row not found", operation)
	default:
		return fmt.Errorf("%s: database operation failed", operation)
	}
}
