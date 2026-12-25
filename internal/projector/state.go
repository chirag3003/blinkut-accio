package projector

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// The status of a projection. Its consumer runs on no replica unless READY,
// and the owner treats what the projection holds as unverified.
const (
	statusReady       = "READY"
	statusRebuilding  = "REBUILDING"
	statusHistoryLost = "HISTORY_LOST"
)

var errPaused = errors.New("the projection waits for an operator to rebuild or recover it")

// checkState reports errPaused while the projection is not READY. It also
// proves that the session holding the lock is alive.
func (r *Runner) checkState(ctx context.Context, conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, r.settings.DBTimeout)
	defer cancel()
	if r.states == "" {
		return conn.Ping(ctx)
	}
	var status string
	err := conn.QueryRow(ctx, `SELECT status FROM `+r.states+`
		WHERE consumer_name = $1 AND stream_name = $2`, r.consumerName, r.stream).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && status == statusReady) {
		r.pausedGauge.Record(ctx, 0)
		return nil
	}
	if err != nil {
		return err
	}
	r.pausedGauge.Record(ctx, 1)
	return errPaused
}

// setState moves the projection to status. READY also starts a generation, so
// that nothing derived from the replaced rows is mistaken for the new ones.
func (r *Runner) setState(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, status string) (generation int64, err error) {
	err = db.QueryRow(ctx, `INSERT INTO `+r.states+` AS s (consumer_name, stream_name, status)
		VALUES ($1, $2, $3)
		ON CONFLICT (consumer_name, stream_name) DO UPDATE
		SET status = EXCLUDED.status, updated_at = now(),
		    generation = s.generation + CASE EXCLUDED.status WHEN 'READY' THEN 1 ELSE 0 END
		RETURNING generation`, r.consumerName, r.stream, status).Scan(&generation)
	return generation, err
}
