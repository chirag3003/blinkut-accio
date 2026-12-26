package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"blinkut/internal/postgres"
	notificationdb "blinkut/services/notification/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type deliveryRequest struct {
	NotificationID   uuid.UUID
	UserID           uuid.UUID
	Channel          string
	NotificationType string
	Message          string
	Attempt          int32
}

type deliveryReceipt struct {
	ProviderMessageID uuid.UUID
	DeliveredAt       time.Time
	Deduplicated      bool
}

type deliveryError struct {
	err       error
	permanent bool
}

func (e *deliveryError) Error() string { return e.err.Error() }
func (e *deliveryError) Unwrap() error { return e.err }

func isPermanentError(err error) bool {
	var de *deliveryError
	return errors.As(err, &de) && de.permanent
}

// mockProvider simulates an external notification provider with configurable
// latency and failures, persisting deduplicated successful deliveries by the
// stable notification_id (deliveries.id) so crashes after send recover cleanly.
type mockProvider struct {
	pool        *pgxpool.Pool
	mode        string
	minDelay    time.Duration
	maxDelay    time.Duration
	failureRate float64
	failFirst   int
}

func newMockProvider(pool *pgxpool.Pool, cfg settings) *mockProvider {
	return &mockProvider{
		pool:        pool,
		mode:        cfg.MockMode,
		minDelay:    cfg.MockMinDelay,
		maxDelay:    cfg.MockMaxDelay,
		failureRate: cfg.MockFailureRate,
		failFirst:   cfg.MockFailFirst,
	}
}

func (p *mockProvider) lookup(ctx context.Context, notificationID uuid.UUID) (deliveryReceipt, bool, error) {
	row, err := notificationdb.New(p.pool).GetMockDelivery(ctx, postgres.UUID(notificationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return deliveryReceipt{}, false, nil
	}
	if err != nil {
		return deliveryReceipt{}, false, &deliveryError{err: err, permanent: false}
	}
	return deliveryReceipt{
		ProviderMessageID: row.ProviderMessageID.Bytes,
		DeliveredAt:       row.DeliveredAt.Time,
		Deduplicated:      true,
	}, true, nil
}

func (p *mockProvider) send(ctx context.Context, req deliveryRequest) (deliveryReceipt, error) {
	if existing, found, err := p.lookup(ctx, req.NotificationID); err != nil {
		return deliveryReceipt{}, err
	} else if found {
		return existing, nil
	}

	if err := p.simulateLatency(ctx); err != nil {
		return deliveryReceipt{}, err
	}
	if err := p.simulateFailure(req.Attempt); err != nil {
		return deliveryReceipt{}, err
	}

	q := notificationdb.New(p.pool)
	row, err := q.InsertMockDelivery(ctx, notificationdb.InsertMockDeliveryParams{
		NotificationID:    postgres.UUID(req.NotificationID),
		UserID:            postgres.UUID(req.UserID),
		Channel:           req.Channel,
		NotificationType:  req.NotificationType,
		Message:           req.Message,
		ProviderMessageID: postgres.UUID(uuid.New()),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		existing, found, lookupErr := p.lookup(ctx, req.NotificationID)
		if lookupErr != nil {
			return deliveryReceipt{}, lookupErr
		}
		if found {
			return existing, nil
		}
		return deliveryReceipt{}, &deliveryError{err: errors.New("mock delivery conflict without row"), permanent: false}
	}
	if err != nil {
		return deliveryReceipt{}, &deliveryError{err: err, permanent: false}
	}
	return deliveryReceipt{
		ProviderMessageID: row.ProviderMessageID.Bytes,
		DeliveredAt:       row.DeliveredAt.Time,
		Deduplicated:      false,
	}, nil
}

func (p *mockProvider) simulateLatency(ctx context.Context) error {
	if p.mode == "timeout" {
		<-ctx.Done()
		return &deliveryError{err: ctx.Err(), permanent: false}
	}
	delay := p.minDelay
	if spread := p.maxDelay - p.minDelay; spread > 0 {
		delay += time.Duration(rand.Int64N(int64(spread) + 1))
	}
	if delay <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return &deliveryError{err: ctx.Err(), permanent: false}
	case <-time.After(delay):
		return nil
	}
}

func (p *mockProvider) simulateFailure(attempt int32) error {
	switch p.mode {
	case "permanent_failure":
		return &deliveryError{err: errors.New("mock provider permanent failure"), permanent: true}
	case "transient_failure":
		return &deliveryError{err: errors.New("mock provider transient failure"), permanent: false}
	}
	if p.failFirst > 0 && int(attempt) <= p.failFirst {
		return &deliveryError{err: errors.New("mock provider transient failure"), permanent: false}
	}
	if p.failureRate > 0 && rand.Float64() < p.failureRate {
		return &deliveryError{err: errors.New("mock provider transient failure"), permanent: false}
	}
	return nil
}
