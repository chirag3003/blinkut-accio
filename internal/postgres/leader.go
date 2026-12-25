package postgres

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

// Leader acquires a session lock on a dedicated connection. A worker uses
// that connection for its transactions so losing leadership fences its writes.
type Leader struct {
	db             *pgx.ConnConfig
	key            string
	timeout, retry time.Duration
}

func NewLeader(databaseURL, applicationName, key string, timeout, retry time.Duration) (*Leader, error) {
	db, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	db.RuntimeParams["application_name"] = applicationName
	// Let PostgreSQL detect a vanished worker even during a long query.
	db.RuntimeParams["client_connection_check_interval"] = "1s"
	db.RuntimeParams["tcp_keepalives_idle"] = "5"
	db.RuntimeParams["tcp_keepalives_interval"] = "2"
	db.RuntimeParams["tcp_keepalives_count"] = "3"
	return &Leader{db: db, key: key, timeout: timeout, retry: retry}, nil
}

// Run waits for the lock, calls work with its owning session, then closes it.
// The caller controls retries after work returns or the session fails.
func (l *Leader) Run(ctx context.Context, work func(*pgx.Conn) error) error {
	connect, cancel := context.WithTimeout(ctx, l.timeout)
	conn, err := pgx.ConnectConfig(connect, l.db)
	cancel()
	if err != nil {
		return errors.New("cannot connect using DATABASE_URL")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		conn.Close(closeCtx)
	}()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, l.timeout)
		var locked bool
		err := conn.QueryRow(attempt, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, l.key).Scan(&locked)
		cancel()
		if err != nil {
			return err
		}
		if locked {
			return work(conn)
		}
		select {
		case <-ctx.Done():
		case <-time.After(l.retry/2 + rand.N(l.retry)):
		}
	}
	return ctx.Err()
}
