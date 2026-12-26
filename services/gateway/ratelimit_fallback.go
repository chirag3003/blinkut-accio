package main

import (
	"math"
	"sync"
	"time"
)

type memoryBucketEntry struct {
	tokens float64
	last   time.Time
}

// memoryBuckets is a bounded per-replica token bucket used only for public
// catalog reads when Redis is unavailable (Flow 07 §7.9).
type memoryBuckets struct {
	mu         sync.Mutex
	maxEntries int
	now        func() time.Time
	entries    map[string]memoryBucketEntry
	ops        uint64
}

func newMemoryBuckets(maxEntries int, now func() time.Time) *memoryBuckets {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &memoryBuckets{
		maxEntries: max(1, maxEntries),
		now:        now,
		entries:    make(map[string]memoryBucketEntry),
	}
}

func (m *memoryBuckets) len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

func (m *memoryBuckets) allow(key string, b tokenBudget) limitDecision {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	idleTTL := time.Duration(math.Ceil((float64(b.burst) / b.rate) * float64(time.Second)))
	if idleTTL < time.Millisecond {
		idleTTL = time.Millisecond
	}

	m.ops++
	if m.ops%256 == 0 {
		m.evictInactiveLocked(now, idleTTL)
	}

	e, ok := m.entries[key]
	if !ok {
		if len(m.entries) >= m.maxEntries {
			m.evictInactiveLocked(now, idleTTL)
		}
		if len(m.entries) >= m.maxEntries {
			m.evictOldestLocked()
		}
		e = memoryBucketEntry{tokens: float64(b.burst), last: now}
	} else {
		elapsed := now.Sub(e.last).Seconds()
		if elapsed > 0 {
			e.tokens = math.Min(float64(b.burst), e.tokens+elapsed*b.rate)
		}
		e.last = now
	}

	var allowed bool
	var retryAfterMS int64
	if e.tokens >= 1 {
		allowed = true
		e.tokens--
	} else {
		retryAfterMS = max(int64(1), int64(math.Ceil(((1-e.tokens)/b.rate)*1000)))
	}
	m.entries[key] = e

	fullRefillS := (float64(b.burst) - e.tokens) / b.rate
	nowFloat := float64(now.Unix()) + float64(now.Nanosecond())/1e9
	resetAt := int64(math.Ceil(nowFloat + fullRefillS))
	if !allowed {
		minReset := now.Unix() + int64(seconds(retryAfterMS))
		if resetAt < minReset {
			resetAt = minReset
		}
	}
	return limitDecision{
		allowed:      allowed,
		limit:        b.burst,
		remaining:    max(0, int(math.Floor(e.tokens))),
		resetAt:      resetAt,
		retryAfterMS: retryAfterMS,
	}
}

func (m *memoryBuckets) evictInactiveLocked(now time.Time, idleTTL time.Duration) {
	for k, e := range m.entries {
		if now.Sub(e.last) >= idleTTL {
			delete(m.entries, k)
		}
	}
}

func (m *memoryBuckets) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, e := range m.entries {
		if first || e.last.Before(oldestTime) {
			oldestKey, oldestTime, first = k, e.last, false
		}
	}
	if !first {
		delete(m.entries, oldestKey)
	}
}
