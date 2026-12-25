package resilience

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrOverloaded is a shared load that found no connection within the budget.
var ErrOverloaded = errors.New("service overloaded")

// budget is what an admitted request may still spend waiting for a database
// connection. It applies until the request has one to change something with:
// from then on a failure may have had an effect and is not an overload.
type budget struct {
	limiter *Limiter

	mu                  sync.Mutex
	left                time.Duration
	dispatched, expired bool
}

type (
	budgetKey   struct{}
	readOnlyKey struct{}
	waitKey     struct{}
)

func budgetFrom(ctx context.Context) *budget {
	b, _ := ctx.Value(budgetKey{}).(*budget)
	return b
}

func (b *budget) overloaded() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.expired
}

// ReadOnly marks reads that leave the request as unexecuted as it was, such as
// a look-up ahead of the transaction.
func ReadOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, readOnlyKey{}, true)
}

// Shared runs a load that several requests wait for, within the budget of the
// one that started it, and returns ErrOverloaded if it found no connection.
// Each waiter then calls Overloaded.
func Shared(ctx context.Context, load func(context.Context) (any, error)) (any, error) {
	parent := budgetFrom(ctx)
	if parent == nil {
		return load(ctx)
	}
	parent.mu.Lock()
	b := &budget{limiter: parent.limiter, left: parent.left}
	parent.mu.Unlock()
	v, err := load(ReadOnly(context.WithValue(ctx, budgetKey{}, b)))
	if err != nil && b.overloaded() {
		return nil, ErrOverloaded
	}
	return v, err
}

// Overloaded refuses the request of ctx, unless it has already executed.
func Overloaded(ctx context.Context) {
	if b := budgetFrom(ctx); b != nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.expired = !b.dispatched
	}
}

// PoolTracer makes the wait for a pooled connection count against the budget.
// Set it as a pool's ConnConfig.Tracer.
type PoolTracer struct{}

type poolWait struct {
	budget *budget
	parent context.Context
	start  time.Time
	cancel context.CancelFunc
}

func (PoolTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (PoolTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (PoolTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	b := budgetFrom(ctx)
	if b == nil {
		return ctx
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dispatched {
		return ctx
	}
	w := &poolWait{budget: b, parent: ctx, start: time.Now()}
	ctx, w.cancel = context.WithTimeout(ctx, b.left)
	return context.WithValue(ctx, waitKey{}, w)
}

func (PoolTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	w, ok := ctx.Value(waitKey{}).(*poolWait)
	if !ok {
		return
	}
	outOfTime := errors.Is(ctx.Err(), context.DeadlineExceeded) && w.parent.Err() == nil
	w.cancel()
	waited := time.Since(w.start)
	b := w.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.left -= waited
	b.limiter.poolWait.Record(context.WithoutCancel(w.parent), waited.Seconds(), b.limiter.group)
	switch {
	case data.Err != nil:
		b.expired = b.expired || outOfTime
	case w.parent.Value(readOnlyKey{}) == nil:
		b.dispatched = true
	}
}
