package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const defaultMockProfile = "mixed"

var validMockProfiles = map[string]bool{
	"mixed":        true,
	"success":      true,
	"failure":      true,
	"duplicate":    true,
	"missing":      true,
	"timeout":      true,
	"late_success": true,
	"manual":       true,
}

type initiatePaymentRequest struct {
	OrderID          uuid.UUID
	PaymentAttemptID uuid.UUID
	Amount           int64
	Currency         string
	Deadline         time.Time
}

// mockProvider is the embedded mock payment provider backed by Checkout's
// payments pool. Operations run outside Checkout's saga transactions.
type mockProvider struct {
	pool               *pgxpool.Pool
	profile            string
	minDelay, maxDelay time.Duration
	failureRate        float64
	refundFailures     int32
}

func loadMockProfile() (string, error) {
	p := os.Getenv("MOCK_PAYMENT_PROFILE")
	if p == "" {
		return defaultMockProfile, nil
	}
	if !validMockProfiles[p] {
		return "", fmt.Errorf("MOCK_PAYMENT_PROFILE %q is not a supported profile", p)
	}
	return p, nil
}

func newMockProvider(pool *pgxpool.Pool) (*mockProvider, error) {
	profile, err := loadMockProfile()
	if err != nil {
		return nil, err
	}
	p := &mockProvider{pool: pool, profile: profile, failureRate: 0.1}
	if p.minDelay, err = config.Duration("MOCK_PAYMENT_MIN_DELAY", time.Second); err != nil {
		return nil, err
	}
	if p.maxDelay, err = config.Duration("MOCK_PAYMENT_MAX_DELAY", 3*time.Second); err != nil {
		return nil, err
	}
	if p.maxDelay < p.minDelay {
		return nil, errors.New("MOCK_PAYMENT_MAX_DELAY must be at least MOCK_PAYMENT_MIN_DELAY")
	}
	if p.refundFailures, err = loadRefundFailures(); err != nil {
		return nil, err
	}
	if rate := os.Getenv("MOCK_PAYMENT_FAILURE_RATE"); rate != "" {
		p.failureRate, err = strconv.ParseFloat(rate, 64)
		if err != nil || !(p.failureRate >= 0 && p.failureRate <= 1) {
			return nil, errors.New("MOCK_PAYMENT_FAILURE_RATE must be between 0 and 1")
		}
	}
	return p, nil
}

// on is the same provider using the pool of the work that calls it, so that a
// checkout flood cannot take the connections that payments need.
func (p *mockProvider) on(pool *pgxpool.Pool) *mockProvider {
	scoped := *p
	scoped.pool = pool
	return &scoped
}

func (p *mockProvider) delay() time.Duration {
	return p.minDelay + time.Duration(rand.Int64N(int64(p.maxDelay-p.minDelay)+1))
}

// initiatePayment creates one durable payment per payment_attempt_id and
// returns the same payment on any retry.
func (p *mockProvider) initiatePayment(ctx context.Context, req initiatePaymentRequest) (checkoutdb.CheckoutMockPayment, error) {
	arg := checkoutdb.InsertMockPaymentParams{
		PaymentID:        "pay_" + uuid.NewString(),
		PaymentAttemptID: pgUUID(req.PaymentAttemptID),
		OrderID:          pgUUID(req.OrderID),
		Amount:           req.Amount,
		Currency:         req.Currency,
		Scenario:         p.profile,
	}
	if arg.Scenario == "mixed" {
		arg.Scenario = "success"
		if rand.Float64() < p.failureRate {
			arg.Scenario = "failure"
		}
	}
	switch arg.Scenario {
	case "success", "failure", "duplicate", "missing":
		arg.ResolvesAt = pgTimestamptz(time.Now().Add(p.delay()))
	case "late_success":
		arg.ResolvesAt = pgTimestamptz(req.Deadline.Add(p.delay()))
	}
	var payment checkoutdb.CheckoutMockPayment
	err := withTx(ctx, p.pool, func(q *checkoutdb.Queries) error {
		var err error
		payment, err = q.InsertMockPayment(ctx, arg)
		if errors.Is(err, pgx.ErrNoRows) {
			payment, err = q.GetMockPaymentByAttempt(ctx, arg.PaymentAttemptID)
			return err
		}
		if err != nil || !payment.ResolvesAt.Valid || payment.Scenario == "missing" {
			return err
		}
		event := paymentEvent{
			EventID: "evt_" + uuid.NewString(), EventType: "payment.succeeded",
			PaymentID: payment.PaymentID, OrderID: req.OrderID.String(), PaymentAttemptID: req.PaymentAttemptID.String(),
			Amount: req.Amount, Currency: req.Currency, OccurredAt: payment.ResolvesAt.Time.UTC(),
		}
		if payment.Scenario == "failure" {
			event.EventType = "payment.failed"
		}
		if err := scheduleDelivery(ctx, q, event); err != nil {
			return err
		}
		if payment.Scenario == "duplicate" {
			return scheduleDelivery(ctx, q, event)
		}
		return nil
	})
	return payment, err
}

func scheduleDelivery(ctx context.Context, q *checkoutdb.Queries, e paymentEvent) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return q.ScheduleDelivery(ctx, checkoutdb.ScheduleDeliveryParams{
		EventID: e.EventID, EventType: e.EventType, PaymentID: e.PaymentID, Payload: payload,
		CorrelationID: telemetry.CorrelationID(ctx), ScheduledAt: pgTimestamptz(e.OccurredAt),
	})
}
