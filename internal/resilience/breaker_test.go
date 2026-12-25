package resilience

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Flow 07 §§7.7.1–7.7.2. Each test runs in a synctest bubble, so sleeping
// moves the breaker's clock without waiting.

var errBroken = errors.New("connection refused")

func breaker(t *testing.T) *Breaker {
	t.Helper()
	b, err := NewBreaker(GatewayReservations)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// answered makes one call answered with status; 0 is no answer at all.
func answered(b *Breaker, status int) (called bool, err error) {
	err = b.Do(context.Background(), func() (int, error) {
		called = true
		if status == 0 {
			return 0, errBroken
		}
		return status, nil
	})
	return called, err
}

func repeat(b *Breaker, status, times int) {
	for range times {
		answered(b, status)
	}
}

func open(b *Breaker) bool {
	called, err := answered(b, http.StatusOK)
	return !called && errors.Is(err, ErrOpen)
}

func TestTenConsecutiveFailuresOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker(t)
		repeat(b, http.StatusOK, 100)
		repeat(b, http.StatusBadGateway, 9)
		if open(b) {
			t.Fatal("open after 9 failures in a row")
		}
		repeat(b, 0, 10)
		if !open(b) {
			t.Fatal("closed after 10 failures in a row")
		}
	})
}

func TestHalfOfTwentyOutcomesFailingOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker(t)
		for range 9 {
			repeat(b, http.StatusOK, 1)
			repeat(b, http.StatusInternalServerError, 1)
		}
		repeat(b, http.StatusOK, 1)
		if open(b) { // The 20th outcome: a success, leaving 9 failures of 20.
			t.Fatal("open below 50%")
		}
		repeat(b, http.StatusInternalServerError, 2)
		if !open(b) {
			t.Fatal("closed with 11 failures of 22")
		}
	})
}

func TestSoldOutAndOverloadKeepItClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker(t)
		for range 100 {
			repeat(b, http.StatusOK, 1)
			repeat(b, http.StatusConflict, 89)
			repeat(b, http.StatusTooManyRequests, 9)
			repeat(b, http.StatusServiceUnavailable, 1)
		}
		if open(b) {
			t.Fatal("open at a failure ratio of 100 in 9,100")
		}
	})
}

func TestFailuresAgeOutOfTheWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := breaker(t)
		repeat(b, 0, 9)
		time.Sleep(11 * time.Second)
		repeat(b, 0, 9)
		if open(b) {
			t.Fatal("failures older than the window counted")
		}
	})
}

// tripped returns a breaker whose cooldown has just ended.
func tripped(t *testing.T) *Breaker {
	t.Helper()
	b := breaker(t)
	repeat(b, 0, 10)
	time.Sleep(5*time.Second - time.Millisecond)
	if !open(b) {
		t.Fatal("called during the cooldown")
	}
	time.Sleep(2 * time.Millisecond)
	return b
}

func TestThreeProbeSuccessesClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := tripped(t)
		repeat(b, http.StatusOK, 2)
		repeat(b, http.StatusNotFound, 1)
		// Closed again: nine failures are not enough to reopen it.
		repeat(b, 0, 9)
		if open(b) {
			t.Fatal("not closed by three successful probes")
		}
	})
}

func TestOneProbeFailureReopens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := tripped(t)
		repeat(b, http.StatusOK, 2)
		repeat(b, http.StatusBadGateway, 1)
		if !open(b) {
			t.Fatal("not reopened")
		}
		time.Sleep(5*time.Second + time.Millisecond)
		if open(b) {
			t.Fatal("no probe after the second cooldown")
		}
	})
}

func TestExcludedResultsDoNotSettleAProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := tripped(t)
		for _, status := range []int{400, 401, 403, 422, 429} {
			if called, _ := answered(b, status); !called {
				t.Fatalf("no replacement probe for %d", status)
			}
		}
		repeat(b, http.StatusOK, 2)
		repeat(b, http.StatusBadGateway, 1)
		if !open(b) {
			t.Fatal("excluded results closed it")
		}
	})
}

func TestOnlyThreeProbesRunAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := tripped(t)
		release := make(chan struct{})
		for range 3 {
			go b.Do(context.Background(), func() (int, error) { <-release; return http.StatusOK, nil })
		}
		synctest.Wait()
		if !open(b) {
			t.Fatal("a fourth probe ran")
		}
		close(release)
		synctest.Wait()
		if open(b) {
			t.Fatal("not closed")
		}
	})
}

func TestClassification(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, c := range map[string]struct {
		ctx    context.Context
		status int
		err    error
		want   outcome
	}{
		"success":             {status: 200, want: succeeded},
		"no status, no error": {want: succeeded},
		"business 404":        {status: 404, err: errBroken, want: succeeded},
		"business 409":        {status: 409, err: errBroken, want: succeeded},
		"downstream 5xx":      {status: 503, want: failed},
		"downstream deadline": {err: context.DeadlineExceeded, want: failed},
		"connection failure":  {err: errBroken, want: failed},
		"unreadable answer":   {status: 200, err: errBroken, want: failed},
		"bad request":         {status: 400, want: excluded},
		"unauthorized":        {status: 401, want: excluded},
		"forbidden":           {status: 403, want: excluded},
		"unprocessable":       {status: 422, want: excluded},
		"overload":            {status: 429, want: overloaded},
		"local rejection":     {err: ErrLocalRejection, want: excluded},
		"feature off":         {status: 503, err: ErrFeatureOff, want: excluded},
		"cancelled":           {err: context.Canceled, want: excluded},
		"caller gave up":      {ctx: cancelled, err: errBroken, want: excluded},
		"answered then gone":  {ctx: cancelled, status: 200, want: succeeded},
	} {
		if c.ctx == nil {
			c.ctx = context.Background()
		}
		if got := classify(c.ctx, c.status, c.err); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
}

func TestDoReturnsWhatTheCallDid(t *testing.T) {
	b := breaker(t)
	rejection := errors.New("sold out")
	if err := b.Do(t.Context(), func() (int, error) { return 409, rejection }); err != rejection {
		t.Fatalf("got %v", err)
	}
	var none *Breaker
	if err := none.Do(t.Context(), func() (int, error) { return 500, rejection }); err != rejection {
		t.Fatalf("got %v", err)
	}
}

func TestStateChangesAreMeasured(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(previous)
	synctest.Test(t, func(t *testing.T) {
		b := tripped(t)
		repeat(b, http.StatusOK, 3)
	})

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	var changes []string
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "resilience.breaker.transitions" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				value := func(key string) string {
					v, _ := point.Attributes.Value(attribute.Key(key))
					return v.AsString()
				}
				changes = append(changes, value("caller")+" "+value("dependency")+" "+value("operation")+" "+value("to"))
			}
		}
	}
	slices.Sort(changes)
	want := []string{
		"gateway inventory reservations closed",
		"gateway inventory reservations half-open",
		"gateway inventory reservations open",
	}
	if !slices.Equal(changes, want) {
		t.Fatalf("measured %q", changes)
	}
}
