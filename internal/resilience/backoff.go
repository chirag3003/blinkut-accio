package resilience

import (
	"math/rand/v2"
	"time"
)

// Backoff is the wait before the next retry: base doubled for every earlier
// one, up to limit, and up to a quarter more as jitter.
func Backoff(base, limit time.Duration, retries int32) time.Duration {
	delay := min(base, limit)
	for ; retries > 0 && delay < limit; retries-- {
		delay += min(delay, limit-delay)
	}
	return delay + time.Duration(rand.Float64()*float64(min(delay/4, limit-delay)))
}
