package main

import (
	"errors"
	"fmt"
	"os"
	"time"

	"blinkut/internal/config"
)

type settings struct {
	Prefetch          int
	IngestTimeout     time.Duration
	IngestRetryMin    time.Duration
	IngestRetryMax    time.Duration
	WorkerInterval    time.Duration
	WorkerBatch       int
	WorkerConcurrency int
	Lease             time.Duration
	DeliveryTimeout   time.Duration
	SaveTimeout       time.Duration
	MaxAttempts       int
	RetryBase         time.Duration
	RetryCap          time.Duration

	MockMode        string
	MockMinDelay    time.Duration
	MockMaxDelay    time.Duration
	MockFailureRate float64
	MockFailFirst   int
}

var validMockModes = map[string]bool{
	"normal":            true,
	"transient_failure": true,
	"permanent_failure": true,
	"timeout":           true,
}

func loadSettings() (settings, error) {
	s := settings{
		Prefetch:          10,
		IngestTimeout:     5 * time.Second,
		IngestRetryMin:    100 * time.Millisecond,
		IngestRetryMax:    5 * time.Second,
		WorkerInterval:    200 * time.Millisecond,
		WorkerBatch:       25,
		WorkerConcurrency: 25,
		Lease:             30 * time.Second,
		DeliveryTimeout:   5 * time.Second,
		SaveTimeout:       5 * time.Second,
		MaxAttempts:       8,
		RetryBase:         time.Second,
		RetryCap:          time.Minute,
		MockMode:          "normal",
		MockMinDelay:      10 * time.Millisecond,
		MockMaxDelay:      50 * time.Millisecond,
		MockFailureRate:   0,
		MockFailFirst:     0,
	}
	var err error
	for key, dst := range map[string]*time.Duration{
		"NOTIFICATION_INGEST_TIMEOUT":   &s.IngestTimeout,
		"NOTIFICATION_INGEST_RETRY_MIN": &s.IngestRetryMin,
		"NOTIFICATION_INGEST_RETRY_MAX": &s.IngestRetryMax,
		"NOTIFICATION_WORKER_INTERVAL":  &s.WorkerInterval,
		"NOTIFICATION_LEASE":            &s.Lease,
		"NOTIFICATION_DELIVERY_TIMEOUT": &s.DeliveryTimeout,
		"NOTIFICATION_SAVE_TIMEOUT":     &s.SaveTimeout,
		"NOTIFICATION_RETRY_BASE":       &s.RetryBase,
		"NOTIFICATION_RETRY_CAP":        &s.RetryCap,
	} {
		if *dst, err = config.Duration(key, *dst); err != nil {
			return settings{}, err
		}
	}
	if s.RetryCap < s.RetryBase {
		return settings{}, errors.New("NOTIFICATION_RETRY_CAP must be at least NOTIFICATION_RETRY_BASE")
	}
	for key, dst := range map[string]*int{
		"NOTIFICATION_PREFETCH":           &s.Prefetch,
		"NOTIFICATION_WORKER_BATCH":       &s.WorkerBatch,
		"NOTIFICATION_WORKER_CONCURRENCY": &s.WorkerConcurrency,
		"NOTIFICATION_MAX_ATTEMPTS":       &s.MaxAttempts,
	} {
		if *dst, err = config.PositiveInt(key, *dst); err != nil {
			return settings{}, err
		}
	}
	if mode := os.Getenv("MOCK_NOTIFICATION_MODE"); mode != "" {
		if !validMockModes[mode] {
			return settings{}, fmt.Errorf("MOCK_NOTIFICATION_MODE %q is not supported", mode)
		}
		s.MockMode = mode
	}
	if s.MockMinDelay, err = config.NonNegativeDuration("MOCK_NOTIFICATION_MIN_DELAY", s.MockMinDelay); err != nil {
		return settings{}, err
	}
	if s.MockMaxDelay, err = config.NonNegativeDuration("MOCK_NOTIFICATION_MAX_DELAY", s.MockMaxDelay); err != nil {
		return settings{}, err
	}
	if s.MockMaxDelay < s.MockMinDelay {
		return settings{}, errors.New("MOCK_NOTIFICATION_MAX_DELAY must be at least MOCK_NOTIFICATION_MIN_DELAY")
	}
	if s.MockFailureRate, err = config.Probability("MOCK_NOTIFICATION_FAILURE_RATE", s.MockFailureRate); err != nil {
		return settings{}, err
	}
	if s.MockFailFirst, err = config.NonNegativeInt("MOCK_NOTIFICATION_FAIL_FIRST", s.MockFailFirst); err != nil {
		return settings{}, err
	}
	return s, nil
}
