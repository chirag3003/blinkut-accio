package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// recoveryWorker finishes checkouts whose request died and asks the provider
// about payments without an outcome. Every replica runs one.
type recoveryWorker struct {
	svc                       *checkoutService
	interval, reconcileEvery  time.Duration
	lateWindow                time.Duration
	batchSize, maxConcurrency int
}

func newRecoveryWorker(svc *checkoutService) (*recoveryWorker, error) {
	w := &recoveryWorker{svc: svc}
	var err error
	if w.interval, err = config.Duration("SAGA_SCAN_INTERVAL", 5*time.Second); err != nil {
		return nil, err
	}
	if w.reconcileEvery, err = config.Duration("PAYMENT_RECONCILE_INTERVAL", 15*time.Second); err != nil {
		return nil, err
	}
	if w.lateWindow, err = config.Duration("PAYMENT_LATE_CAPTURE_WINDOW", 24*time.Hour); err != nil {
		return nil, err
	}
	if w.batchSize, err = config.PositiveInt("SAGA_SCAN_BATCH", 100); err != nil {
		return nil, err
	}
	if w.maxConcurrency, err = config.PositiveInt("SAGA_SCAN_CONCURRENCY", 10); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *recoveryWorker) recoverSagas(ctx context.Context) error {
	owner, ttl := postgres.UUID(uuid.New()), w.svc.saga.leaseTTL
	rows, err := checkoutdb.New(w.svc.pool).ClaimDueSagas(ctx, checkoutdb.ClaimDueSagasParams{
		Owner: owner, Ttl: ttl.Seconds(), BatchSize: int32(w.batchSize),
	})
	if err != nil || len(rows) == 0 {
		return err
	}
	defer keepLeases(ctx, w.svc.pool, owner, ttl)()

	var jobs sync.WaitGroup
	slots := make(chan struct{}, w.maxConcurrency)
	for _, row := range rows {
		slots <- struct{}{}
		jobs.Go(func() {
			defer func() { <-slots }()
			w.recoverSaga(jobContext(ctx, row.CorrelationID.String, "order_id", row.OrderID, "payment_attempt_id", row.PaymentAttemptID), row)
		})
	}
	jobs.Wait()
	return nil
}

// keepLeases renews every saga lease still held by owner until stop is called.
// It only avoids duplicate work. What protects the data is that each save
// checks the owner.
func keepLeases(ctx context.Context, pool *pgxpool.Pool, owner pgtype.UUID, ttl time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var renewal sync.WaitGroup
	renewal.Go(func() {
		scan(ctx, ttl/3, func(ctx context.Context) error {
			return checkoutdb.New(pool).RenewSagaLeases(ctx, checkoutdb.RenewSagaLeasesParams{Owner: owner, Ttl: ttl.Seconds()})
		})
	})
	return func() {
		cancel()
		renewal.Wait()
	}
}

func (w *recoveryWorker) recoverSaga(ctx context.Context, s checkoutdb.ClaimDueSagasRow) {
	step := w.resumeInitiation
	if s.CurrentStep == stepPaymentInitiated {
		step = w.reconcilePayment
	}
	log := telemetry.Logger(ctx).With("step", s.CurrentStep, "retries", s.RetryCount)
	err := step(ctx, s)
	switch {
	case ctx.Err() != nil:
	case errors.Is(err, errLeaseLost), errors.Is(err, errCheckoutInProgress):
		log.Info("saga taken over by another owner")
	case err != nil:
		log.Warn("saga recovery did not finish", "reason", err)
	case s.CurrentStep != stepPaymentInitiated:
		log.Info("interrupted checkout resumed")
	}
}

// resumeInitiation continues exactly as the original request would have, with
// the same order, attempt and key.
func (w *recoveryWorker) resumeInitiation(ctx context.Context, s checkoutdb.ClaimDueSagasRow) error {
	in, err := checkoutdb.New(w.svc.pool).GetInitiation(ctx, s.PaymentAttemptID)
	if err != nil {
		return err // The lease expires and the saga is claimed again.
	}
	_, err = w.svc.initiate(ctx, in.UserID.Bytes, in.ReservationID.Bytes, in.IdempotencyKey, &sagaLease{
		OrderID: s.OrderID.Bytes, AttemptID: s.PaymentAttemptID.Bytes, SagaID: s.ID.Bytes,
		LeaseOwner: s.LeaseOwner.Bytes, Step: s.CurrentStep, IsFirstBind: in.EventVersion == 0,
		Amount: in.Amount.Int64, Currency: in.Currency, Deadline: in.PaymentDeadline.Time, RetryCount: s.RetryCount,
	})
	return err
}
