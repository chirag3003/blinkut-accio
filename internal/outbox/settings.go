package outbox

import (
	"errors"
	"time"

	"blinkut/internal/config"
)

type settings struct {
	batchSize, maxAttempts, cleanupBatch int

	lease, confirmTimeout, leaderRetry time.Duration
	pollMin, pollMax                   time.Duration
	retryMin, retryMax                 time.Duration
	cleanupInterval, retention         time.Duration
}

func loadSettings() (settings, error) {
	var s settings
	for key, v := range map[string]struct {
		dst      *int
		fallback int
	}{
		"OUTBOX_BATCH_SIZE":    {&s.batchSize, 100},
		"OUTBOX_MAX_ATTEMPTS":  {&s.maxAttempts, 10},
		"OUTBOX_CLEANUP_BATCH": {&s.cleanupBatch, 1000},
	} {
		n, err := config.PositiveInt(key, v.fallback)
		if err != nil {
			return settings{}, err
		}
		*v.dst = n
	}
	for key, v := range map[string]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		"OUTBOX_LEASE":            {&s.lease, 10 * time.Second},
		"OUTBOX_CONFIRM_TIMEOUT":  {&s.confirmTimeout, 5 * time.Second},
		"OUTBOX_LEADER_RETRY":     {&s.leaderRetry, time.Second},
		"OUTBOX_POLL_MIN":         {&s.pollMin, 50 * time.Millisecond},
		"OUTBOX_POLL_MAX":         {&s.pollMax, 200 * time.Millisecond},
		"OUTBOX_RETRY_MIN":        {&s.retryMin, 100 * time.Millisecond},
		"OUTBOX_RETRY_MAX":        {&s.retryMax, 30 * time.Second},
		"OUTBOX_CLEANUP_INTERVAL": {&s.cleanupInterval, 5 * time.Minute},
		"OUTBOX_RETENTION":        {&s.retention, 24 * time.Hour},
	} {
		d, err := config.Duration(key, v.fallback)
		if err != nil {
			return settings{}, err
		}
		*v.dst = d
	}
	// A batch must be able to record its results while it still owns the rows.
	if s.lease <= s.confirmTimeout {
		return settings{}, errors.New("OUTBOX_LEASE must be longer than OUTBOX_CONFIRM_TIMEOUT")
	}
	return s, nil
}
