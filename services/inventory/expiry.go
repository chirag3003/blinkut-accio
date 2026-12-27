package main

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// expireReservationResult ends a live reservation as EXPIRED, returns its units
// and writes ReservationExpired, or does nothing. With onlyIfDue false it also
// ends a payment-pending one whose original deadline has passed.
func expireReservationResult(ctx context.Context, q *inventorydb.Queries, id uuid.UUID, onlyIfDue bool) (bool, error) {
	ended, ok, err := endReservation(ctx, q, id, "EXPIRED", onlyIfDue)
	if err != nil || !ok {
		return false, err
	}
	stock, err := returnStock(ctx, q, ended.StoreID, ended.ProductID, ended.Qty)
	if err != nil {
		return false, err
	}
	return true, insertReservationExpiredOutbox(ctx, q, ended.StoreID, ended.ProductID, stock, id, ended.Qty, telemetry.CorrelationID(ctx), time.Now())
}

// sweeper expires overdue reservations. Every replica runs one.
type sweeper struct {
	pool      *pgxpool.Pool
	interval  time.Duration
	batchSize int32
	metrics   *inventoryMetrics
}

func newSweeper(pool *pgxpool.Pool, metrics *inventoryMetrics) (*sweeper, error) {
	interval, err := config.Duration("EXPIRY_SWEEP_INTERVAL", time.Second)
	if err != nil {
		return nil, err
	}
	batchSize, err := config.PositiveInt("EXPIRY_BATCH_SIZE", 500)
	if err != nil {
		return nil, err
	}
	return &sweeper{pool: pool, interval: interval, batchSize: int32(batchSize), metrics: metrics}, nil
}

type dueReservation = inventorydb.ClaimDueActiveReservationsRow

// claimDue locks up to limit overdue reservations that nobody else holds.
type claimDue func(ctx context.Context, q *inventorydb.Queries, limit int32) ([]dueReservation, error)

func claimDueActive(ctx context.Context, q *inventorydb.Queries, limit int32) ([]dueReservation, error) {
	return q.ClaimDueActiveReservations(ctx, limit)
}

// claimDuePending scans payment deadlines.
func claimDuePending(ctx context.Context, q *inventorydb.Queries, limit int32) ([]dueReservation, error) {
	rows, err := q.ClaimDuePendingReservations(ctx, limit)
	due := make([]dueReservation, len(rows))
	for i, row := range rows {
		due[i] = dueReservation(row)
	}
	return due, err
}

// run sweeps every interval until ctx is done.
func (s *sweeper) run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, claim := range []claimDue{claimDueActive, claimDuePending} {
			// A full batch means more are waiting.
			for n := int(s.batchSize); n == int(s.batchSize) && ctx.Err() == nil; {
				var err error
				if n, err = s.sweep(ctx, claim); err != nil && ctx.Err() == nil {
					slog.Warn("reservation expiry failed", "error", err)
				}
			}
		}
	}
}

// sweep claims and expires one batch in one transaction.
func (s *sweeper) sweep(ctx context.Context, claim claimDue) (n int, err error) {
	// No correlation is saved with a Reservation, so each expiry gets its own,
	// which its event and log line share.
	var expired []context.Context
	err = withTx(ctx, s.pool, func(q *inventorydb.Queries) error {
		expired = nil
		due, err := claim(ctx, q, s.batchSize)
		if err != nil {
			return err
		}
		n = len(due)
		// Stock rows are locked in key order, so sweepers cannot deadlock.
		slices.SortFunc(due, func(a, b dueReservation) int {
			return cmp.Or(cmp.Compare(a.StoreID, b.StoreID), cmp.Compare(a.ProductID, b.ProductID))
		})
		for _, r := range due {
			job := telemetry.With(telemetry.WithCorrelationID(ctx, uuid.NewString()), "reservation_id", uuid.UUID(r.ID.Bytes))
			ok, err := expireReservationResult(job, q, r.ID.Bytes, true)
			if err != nil {
				return err
			}
			if ok {
				expired = append(expired, job)
			}
		}
		return nil
	})
	if err != nil {
		s.metrics.recordStockError(ctx, err)
		return 0, err
	}
	if len(expired) > 0 {
		s.metrics.expired.Add(ctx, int64(len(expired)))
	}
	for _, job := range expired {
		telemetry.Logger(job).Info("reservation expired")
	}
	return n, nil
}
