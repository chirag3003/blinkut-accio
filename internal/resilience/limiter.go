package resilience

import (
	"context"
	"strings"
	"time"

	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Group is an operation group. Its name, in capitals, prefixes the variables
// that override its limits.
type Group string

const (
	Reservations Group = "reservation"
	CartReads    Group = "cart_read"
	CartEdits    Group = "cart_edit"
	Checkout     Group = "checkout"
	Catalog      Group = "catalog"
	Orders       Group = "orders"
	Webhooks     Group = "webhook"
)

// Limits bound one group on one replica.
type Limits struct {
	InFlight, Waiting int
	MaxWait           time.Duration
}

// defaults are the table of Flow 07 §7.6. The groups that the Gateway forwards
// to one service together stay below its PROXY_MAX_CONNS.
var defaults = map[Group]Limits{
	Reservations: {100, 200, 200 * time.Millisecond},
	CartReads:    {200, 200, 100 * time.Millisecond},
	CartEdits:    {100, 100, 200 * time.Millisecond},
	Checkout:     {50, 100, 200 * time.Millisecond},
	Catalog:      {500, 500, 100 * time.Millisecond},
	Orders:       {200, 200, 100 * time.Millisecond},
	Webhooks:     {100, 100, 200 * time.Millisecond},
}

// Limiter admits a bounded number of requests of one group, lets a bounded
// number wait for a place and refuses the rest.
type Limiter struct {
	slots, waiting chan struct{}
	maxWait        time.Duration

	group            metric.MeasurementOption
	inFlight, queued metric.Int64UpDownCounter
	rejections       metric.Int64Counter
	poolWait         metric.Float64Histogram
}

// NewLimiter reads <GROUP>_CONCURRENCY, <GROUP>_QUEUE_SIZE and
// <GROUP>_QUEUE_TIMEOUT over the group's defaults.
func NewLimiter(g Group) (*Limiter, error) {
	limits, prefix := defaults[g], strings.ToUpper(string(g))
	var err error
	if limits.InFlight, err = config.PositiveInt(prefix+"_CONCURRENCY", limits.InFlight); err != nil {
		return nil, err
	}
	if limits.Waiting, err = config.PositiveInt(prefix+"_QUEUE_SIZE", limits.Waiting); err != nil {
		return nil, err
	}
	if limits.MaxWait, err = config.Duration(prefix+"_QUEUE_TIMEOUT", limits.MaxWait); err != nil {
		return nil, err
	}
	return newLimiter(g, limits)
}

func newLimiter(g Group, limits Limits) (*Limiter, error) {
	l := &Limiter{
		slots: make(chan struct{}, limits.InFlight), waiting: make(chan struct{}, limits.Waiting),
		maxWait: limits.MaxWait,
		group:   metric.WithAttributes(attribute.String("group", string(g))),
	}
	meter := otel.Meter("blinkut")
	var err error
	if l.inFlight, err = meter.Int64UpDownCounter("resilience.in_flight"); err != nil {
		return nil, err
	}
	if l.queued, err = meter.Int64UpDownCounter("resilience.queue.depth"); err != nil {
		return nil, err
	}
	if l.rejections, err = meter.Int64Counter("resilience.rejections"); err != nil {
		return nil, err
	}
	l.poolWait, err = meter.Float64Histogram("resilience.pool.wait", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 2.5))
	return l, err
}

// InFlight is how many requests run at once.
func (l *Limiter) InFlight() int { return cap(l.slots) }

// Handler is the limiter as middleware.
func (l *Limiter) Handler(c fiber.Ctx) error { return l.Run(c, c.Next) }

// Run calls next while holding a place. A request that finds none in time, or
// that then cannot get a database connection within what is left of its wait,
// is refused with 429 SERVICE_OVERLOADED before it has done anything.
func (l *Limiter) Run(c fiber.Ctx, next func() error) error {
	ctx, release, ok := l.admit(c.Context())
	if !ok {
		return Refuse(c)
	}
	defer release()
	c.SetContext(ctx)
	err := next()
	if budgetFrom(ctx).overloaded() {
		l.reject(ctx, "pool_wait")
		return Refuse(c)
	}
	return err
}

// Refuse answers a request that was shed before it had any effect.
func Refuse(c fiber.Ctx) error {
	c.Set("Retry-After", "1")
	return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{"code": "SERVICE_OVERLOADED"})
}

// admit takes a place, waiting for one if the queue has room. The context it
// returns carries what is left of the wait budget.
func (l *Limiter) admit(ctx context.Context) (context.Context, func(), bool) {
	start := time.Now()
	select {
	case l.slots <- struct{}{}:
	default:
		if reason := l.wait(ctx); reason != "" {
			l.reject(ctx, reason)
			return ctx, nil, false
		}
	}
	l.inFlight.Add(ctx, 1, l.group)
	release := func() {
		<-l.slots
		l.inFlight.Add(context.WithoutCancel(ctx), -1, l.group)
	}
	b := &budget{left: l.maxWait - time.Since(start), limiter: l}
	return context.WithValue(ctx, budgetKey{}, b), release, true
}

// wait queues for a slot and returns why none was taken.
func (l *Limiter) wait(ctx context.Context) string {
	select {
	case l.waiting <- struct{}{}:
	default:
		return "queue_full"
	}
	l.queued.Add(ctx, 1, l.group)
	defer func() {
		<-l.waiting
		l.queued.Add(context.WithoutCancel(ctx), -1, l.group)
	}()
	expired := time.NewTimer(l.maxWait)
	defer expired.Stop()
	select {
	case l.slots <- struct{}{}:
		return ""
	case <-expired.C:
		return "wait_expired"
	case <-ctx.Done():
		return "cancelled"
	}
}

func (l *Limiter) reject(ctx context.Context, reason string) {
	l.rejections.Add(context.WithoutCancel(ctx), 1, l.group, metric.WithAttributes(attribute.String("reason", reason)))
}
