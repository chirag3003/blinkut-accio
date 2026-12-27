package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// How a saga ended, the only label of its duration.
const (
	sagaConfirmed     = "confirmed"
	sagaPaymentFailed = "payment_failed"
	sagaTimedOut      = "timed_out"
	sagaRefunded      = "refunded"
)

// checkoutMetrics are Flow 08's Checkout instruments. A transition is counted
// only after the transaction that made it has committed, so a replay or a
// duplicate, which makes none, is not counted.
type checkoutMetrics struct {
	ordersCreated, ordersConfirmed   metric.Int64Counter
	paymentsFailed, paymentsTimedOut metric.Int64Counter
	refundsCompleted                 metric.Int64Counter
	sagaDuration, webhookDuration    metric.Float64Histogram
}

func newCheckoutMetrics(ctx context.Context) (*checkoutMetrics, error) {
	meter := otel.Meter("blinkut")
	m := &checkoutMetrics{}
	var errs []error
	for name, dst := range map[string]*metric.Int64Counter{
		"checkout.orders.created":     &m.ordersCreated,
		"checkout.orders.confirmed":   &m.ordersConfirmed,
		"checkout.payments.failed":    &m.paymentsFailed,
		"checkout.payments.timed_out": &m.paymentsTimedOut,
		"checkout.refunds.completed":  &m.refundsCompleted,
	} {
		counter, err := meter.Int64Counter(name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		counter.Add(ctx, 0) // Exported from the start, not only once it happens.
		*dst = counter
	}
	var err error
	m.sagaDuration, err = meter.Float64Histogram("checkout.saga.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 900, 1800, 3600, 21600, 86400))
	errs = append(errs, err)
	m.webhookDuration, err = meter.Float64Histogram("checkout.webhook.processing.duration", metric.WithUnit("s"),
		telemetry.DurationBuckets)
	errs = append(errs, err)
	return m, errors.Join(errs...)
}

// sagaEnded records a saga that took seconds from its initiation to result.
func (m *checkoutMetrics) sagaEnded(ctx context.Context, seconds float64, result string) {
	m.sagaDuration.Record(ctx, seconds, metric.WithAttributes(attribute.String("result", result)))
}

// applied is the counted part of what a payment or refund outcome changed. It
// is recorded once the caller's transaction has committed.
type applied struct {
	paymentFailed, refunded bool
	refundedAfter           float64 // The saga's age in seconds.
}

func (m *checkoutMetrics) outcome(ctx context.Context, a applied) {
	if a.paymentFailed {
		m.paymentsFailed.Add(ctx, 1)
	}
	if a.refunded {
		m.refundsCompleted.Add(ctx, 1)
		m.sagaEnded(ctx, a.refundedAfter, sagaRefunded)
	}
}

// receiptHandled times one go at applying a stored webhook.
func (m *checkoutMetrics) receiptHandled(ctx context.Context, start time.Time, result string) {
	m.webhookDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("result", result)))
}
