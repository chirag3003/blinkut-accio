package main

import (
	"context"
	"errors"

	"blinkut/internal/resilience"

	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"
)

// Bounded Redis calls behind the breaker, and collapsed loads.

// wait returns after the loads in flight have finished with the pool.
func (c *cache) wait() { c.loading.Wait() }

// call runs one bounded Redis operation behind the breaker.
func (c *cache) call(ctx context.Context, operation string, fn func(context.Context) error) error {
	_, err := c.breaker.Execute(func() (struct{}, error) {
		ctx, cancel := context.WithTimeout(ctx, c.settings.timeout)
		defer cancel()
		if err := fn(ctx); !errors.Is(err, goredis.Nil) {
			return struct{}{}, err
		}
		return struct{}{}, nil
	})
	if err != nil {
		c.failures.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation)))
	}
	return err
}

// count records one read of a cache as a hit, stale or a miss.
func (c *cache) count(ctx context.Context, name, result string) {
	c.reads.Add(ctx, 1, metric.WithAttributes(attribute.String("cache", name), attribute.String("result", result)))
}

// startFlight loads key once per replica at a time. The load outlives a
// caller that gives up, but never fillTimeout.
func (c *cache) startFlight(ctx context.Context, key string, load func(context.Context) (any, error)) <-chan singleflight.Result {
	ctx = context.WithoutCancel(ctx)
	return c.flights.DoChan(key, func() (any, error) {
		c.loading.Add(1)
		defer c.loading.Done()
		ctx, cancel := context.WithTimeout(ctx, c.settings.fillTimeout)
		defer cancel()
		return resilience.Shared(ctx, load)
	})
}

func await[T any](ctx context.Context, flight <-chan singleflight.Result) (T, error) {
	var zero T
	select {
	case res := <-flight:
		if res.Err != nil {
			if errors.Is(res.Err, resilience.ErrOverloaded) {
				resilience.Overloaded(ctx)
			}
			return zero, res.Err
		}
		return res.Val.(T), nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}
