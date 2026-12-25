package resilience

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// hold is far longer than any test runs, so only the test ends a wait.
const hold = time.Hour

func limiter(t *testing.T, limits Limits) *Limiter {
	t.Helper()
	l, err := newLimiter("test", limits)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// queue starts a waiter and returns once it holds a place in the queue.
func queue(t *testing.T, ctx context.Context, l *Limiter) <-chan bool {
	t.Helper()
	admitted := make(chan bool, 1)
	before := len(l.waiting)
	go func() {
		_, _, ok := l.admit(ctx)
		admitted <- ok
	}()
	for deadline := time.Now().Add(10 * time.Second); len(l.waiting) == before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("waiter never queued")
		}
	}
	return admitted
}

func TestAdmission(t *testing.T) {
	ctx := t.Context()
	l := limiter(t, Limits{InFlight: 1, Waiting: 1, MaxWait: hold})
	_, release, ok := l.admit(ctx)
	if !ok {
		t.Fatal("free slot refused")
	}

	gone, cancel := context.WithCancel(ctx)
	waiter := queue(t, gone, l)
	if _, _, ok := l.admit(ctx); ok {
		t.Fatal("admitted past a full queue")
	}
	cancel()
	if <-waiter {
		t.Fatal("cancelled waiter admitted")
	}

	// The cancelled waiter's place is free again, and gets the next slot.
	waiter = queue(t, ctx, l)
	release()
	if !<-waiter {
		t.Fatal("waiter not admitted after a release")
	}
}

func TestExpiredWaiterFreesItsPlace(t *testing.T) {
	l := limiter(t, Limits{InFlight: 1, Waiting: 1, MaxWait: time.Millisecond})
	if _, _, ok := l.admit(t.Context()); !ok {
		t.Fatal("free slot refused")
	}
	if _, _, ok := l.admit(t.Context()); ok {
		t.Fatal("admitted without a slot")
	}
	if len(l.waiting) != 0 {
		t.Fatal("expired waiter kept its place")
	}
}

// acquire stands in for pgxpool: it traces one acquisition that either gets a
// connection or waits until its context ends.
func acquire(ctx context.Context, free bool) error {
	var tracer PoolTracer
	ctx = tracer.TraceAcquireStart(ctx, nil, acquireStart)
	var err error
	if !free {
		<-ctx.Done()
		err = ctx.Err()
	}
	tracer.TraceAcquireEnd(ctx, nil, acquireEnd(err))
	return err
}

func TestPoolWaitSharesTheBudget(t *testing.T) {
	admitted := func() (context.Context, *budget) {
		l := limiter(t, Limits{InFlight: 1, MaxWait: time.Millisecond, Waiting: 1})
		ctx, _, _ := l.admit(t.Context())
		return ctx, budgetFrom(ctx)
	}

	ctx, b := admitted()
	if acquire(ctx, false) == nil || !b.overloaded() {
		t.Fatal("a wait for the first connection is an overload")
	}

	// A read leaves the request unexecuted, so the next wait is still bounded.
	ctx, b = admitted()
	if err := acquire(ReadOnly(ctx), true); err != nil {
		t.Fatal(err)
	}
	if acquire(ctx, false) == nil || !b.overloaded() {
		t.Fatal("a wait after a read is an overload")
	}

	// Once dispatched, a later wait is bounded only by the request.
	ctx, b = admitted()
	if err := acquire(ctx, true); err != nil {
		t.Fatal(err)
	}
	later, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if acquire(later, false) == nil || b.overloaded() {
		t.Fatal("a timeout after dispatch reported as a rejection")
	}

	// A shared load gets the same bound and reports it to those who waited.
	ctx, b = admitted()
	_, err := Shared(ctx, func(ctx context.Context) (any, error) { return nil, acquire(ctx, false) })
	if err != ErrOverloaded || b.overloaded() {
		t.Fatalf("shared load: %v", err)
	}
	Overloaded(ctx)
	if !b.overloaded() {
		t.Fatal("waiter not marked")
	}
}

var acquireStart pgxpool.TraceAcquireStartData

func acquireEnd(err error) pgxpool.TraceAcquireEndData {
	return pgxpool.TraceAcquireEndData{Err: err}
}
