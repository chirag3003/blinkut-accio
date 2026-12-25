package resilience

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Circuit names one breaker: who calls which dependency for which operations.
type Circuit struct{ Caller, Dependency, Operation string }

// The circuits there are (Flow 07 §7.7). Each replica keeps its own state.
var (
	GatewayReservations = Circuit{"gateway", "inventory", "reservations"}
	GatewayCartReads    = Circuit{"gateway", "inventory", "cart_reads"}
	GatewayCheckout     = Circuit{"gateway", "checkout", "checkout"}
	GatewayOrderReads   = Circuit{"gateway", "checkout", "order_reads"}
	GatewayWebhooks     = Circuit{"gateway", "checkout", "webhooks"}
	GatewayCatalogReads = Circuit{"gateway", "catalog", "catalog_reads"}
	GatewayRateLimits   = Circuit{"gateway", "redis", "rate_limits"}

	CheckoutBind    = Circuit{"checkout", "inventory", "bind"}
	CheckoutConfirm = Circuit{"checkout", "inventory", "confirm"}
	CheckoutRelease = Circuit{"checkout", "inventory", "release"}

	CatalogCache = Circuit{"catalog", "redis", "cache"}
)

var (
	// ErrOpen is a call that was not made: the circuit is open, or all its
	// probes are taken.
	ErrOpen = errors.New("circuit breaker is open")
	// ErrLocalRejection marks a call this process turned away before it
	// reached the dependency.
	ErrLocalRejection = errors.New("rejected locally")
)

// outcome is what one call says about its dependency (§7.7.1).
type outcome string

const (
	succeeded  outcome = "success"
	failed     outcome = "failure"
	excluded   outcome = "excluded"
	overloaded outcome = "overload" // Excluded, and counted apart.
	rejected   outcome = "rejected" // Not made at all.
)

// classify reads the status a call was answered with, 0 for none, and its
// error. A 404 or 409 is an answer the business expects, such as sold out.
func classify(ctx context.Context, status int, err error) outcome {
	switch {
	case status == 404 || status == 409:
		return succeeded
	case status == 429:
		return overloaded
	case status >= 400 && status < 500:
		return excluded
	case err != nil && (errors.Is(err, ErrLocalRejection) || errors.Is(err, ErrFeatureOff) ||
		errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled)):
		return excluded
	case err != nil || status >= 500:
		return failed
	}
	return succeeded
}

type breakerSettings struct {
	consecutive, outcomes, percent, probes int
	window, bucket, open                   time.Duration
}

// loadBreakerSettings reads BREAKER_* over §7.7.2's rules.
func loadBreakerSettings() (s breakerSettings, err error) {
	for _, v := range []struct {
		name     string
		fallback int
		dst      *int
	}{
		{"CONSECUTIVE_FAILURES", 10, &s.consecutive},
		{"MIN_OUTCOMES", 20, &s.outcomes},
		{"FAILURE_PERCENT", 50, &s.percent},
		{"PROBES", 3, &s.probes},
	} {
		if *v.dst, err = config.PositiveInt("BREAKER_"+v.name, v.fallback); err != nil {
			return s, err
		}
	}
	for _, v := range []struct {
		name     string
		fallback time.Duration
		dst      *time.Duration
	}{
		{"WINDOW", 10 * time.Second, &s.window},
		{"BUCKET", time.Second, &s.bucket},
		{"OPEN_TIMEOUT", 5 * time.Second, &s.open},
	} {
		if *v.dst, err = config.Duration("BREAKER_"+v.name, v.fallback); err != nil {
			return s, err
		}
	}
	return s, nil
}

var (
	errFailed   = errors.New("failed call")
	errExcluded = errors.New("excluded call")
)

// Breaker stops calling a dependency that keeps failing and probes it until it
// answers again.
type Breaker struct {
	cb      *gobreaker.CircuitBreaker[struct{}]
	calls   metric.Int64Counter
	circuit []attribute.KeyValue
}

func NewBreaker(c Circuit) (*Breaker, error) {
	s, err := loadBreakerSettings()
	if err != nil {
		return nil, err
	}
	b := &Breaker{circuit: []attribute.KeyValue{
		attribute.String("caller", c.Caller),
		attribute.String("dependency", c.Dependency),
		attribute.String("operation", c.Operation),
	}}
	meter := otel.Meter("blinkut")
	if b.calls, err = meter.Int64Counter("resilience.breaker.calls"); err != nil {
		return nil, err
	}
	transitions, err := meter.Int64Counter("resilience.breaker.transitions")
	if err != nil {
		return nil, err
	}
	b.cb = gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:        c.Caller + "-" + c.Dependency + "-" + c.Operation,
		MaxRequests: uint32(s.probes),
		Interval:    s.window, BucketPeriod: s.bucket, Timeout: s.open,
		ReadyToTrip: func(n gobreaker.Counts) bool {
			counted := int(n.TotalSuccesses + n.TotalFailures)
			return int(n.ConsecutiveFailures) >= s.consecutive ||
				(counted >= s.outcomes && 100*int(n.TotalFailures) >= s.percent*counted)
		},
		IsSuccessful: func(err error) bool { return err == nil },
		IsExcluded:   func(err error) bool { return errors.Is(err, errExcluded) },
		OnStateChange: func(_ string, from, to gobreaker.State) {
			ctx := context.Background()
			telemetry.Logger(ctx).Warn("circuit breaker changed state",
				"caller", c.Caller, "dependency", c.Dependency, "operation", c.Operation,
				"from", from.String(), "to", to.String())
			transitions.Add(ctx, 1, metric.WithAttributes(b.circuit...),
				metric.WithAttributes(attribute.String("from", from.String()), attribute.String("to", to.String())))
		},
	})
	return b, nil
}

// Do makes one call through the circuit, or returns ErrOpen without making it.
// call reports the status it was answered with, 0 if it got none or the
// dependency does not speak HTTP, and its error, which Do returns unchanged.
// A nil Breaker just makes the call.
func (b *Breaker) Do(ctx context.Context, call func() (status int, err error)) error {
	if b == nil {
		_, err := call()
		return err
	}
	var result error
	_, err := b.cb.Execute(func() (struct{}, error) {
		status, err := call()
		result = err
		o := classify(ctx, status, err)
		b.count(ctx, o)
		switch o {
		case succeeded:
			return struct{}{}, nil
		case failed:
			return struct{}{}, errFailed
		}
		return struct{}{}, errExcluded
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		b.count(ctx, rejected)
		return ErrOpen
	}
	return result
}

func (b *Breaker) count(ctx context.Context, o outcome) {
	b.calls.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(b.circuit...),
		metric.WithAttributes(attribute.String("outcome", string(o))))
}
