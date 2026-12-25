package main

import (
	"context"
	"errors"
	"fmt"
	"os"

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

type mockPayment struct {
	PaymentID        string
	PaymentAttemptID uuid.UUID
	OrderID          uuid.UUID
	Amount           int64
	Currency         string
	Scenario         string
	Status           string
}

type initiatePaymentRequest struct {
	OrderID          uuid.UUID
	PaymentAttemptID uuid.UUID
	Amount           int64
	Currency         string
}

// mockProvider is the embedded mock payment provider backed by Checkout's
// payments pool. Operations run outside Checkout's saga transactions.
type mockProvider struct {
	pool    *pgxpool.Pool
	profile string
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

func newMockProvider(pool *pgxpool.Pool, profile string) *mockProvider {
	return &mockProvider{pool: pool, profile: profile}
}

// initiatePayment creates one durable payment per payment_attempt_id and
// returns the same payment on any retry.
func (p *mockProvider) initiatePayment(ctx context.Context, req initiatePaymentRequest) (mockPayment, error) {
	q := checkoutdb.New(p.pool)
	row, err := q.InsertMockPayment(ctx, checkoutdb.InsertMockPaymentParams{
		PaymentID:        "pay_" + uuid.NewString(),
		PaymentAttemptID: pgUUID(req.PaymentAttemptID),
		OrderID:          pgUUID(req.OrderID),
		Amount:           req.Amount,
		Currency:         req.Currency,
		Scenario:         p.profile,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		existing, getErr := q.GetMockPaymentByAttempt(ctx, pgUUID(req.PaymentAttemptID))
		if getErr != nil {
			return mockPayment{}, getErr
		}
		return mockPayment{
			PaymentID:        existing.PaymentID,
			PaymentAttemptID: existing.PaymentAttemptID.Bytes,
			OrderID:          existing.OrderID.Bytes,
			Amount:           existing.Amount,
			Currency:         existing.Currency,
			Scenario:         existing.Scenario,
			Status:           existing.Status,
		}, nil
	}
	if err != nil {
		return mockPayment{}, err
	}
	return mockPayment{
		PaymentID:        row.PaymentID,
		PaymentAttemptID: row.PaymentAttemptID.Bytes,
		OrderID:          row.OrderID.Bytes,
		Amount:           row.Amount,
		Currency:         row.Currency,
		Scenario:         row.Scenario,
		Status:           row.Status,
	}, nil
}
