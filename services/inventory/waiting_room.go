package main

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"net/url"
	"strconv"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// waitingRetryAfter is how many seconds a queued customer waits to ask again.
const waitingRetryAfter = 1

// waitingRoomsKey tracks expiry keys of rooms that currently have a queue so
// depth sampling never scans the Redis keyspace.
const waitingRoomsKey = "waiting:rooms"

// waitingRoomBuckets span fast retries through multi-minute flash-sale queues, in seconds.
var waitingRoomBuckets = metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)

// The Gateway recognises this code as one feature being off, not Inventory
// failing.
var errWaitingRoomUnavailable = &service.Rejection{Status: 503, Code: "WAITING_ROOM_UNAVAILABLE", RetryAfter: 5}

//go:embed scripts/waiting_room.lua
var waitingRoomLua string

var waitingRoomScript = redis.NewScript(waitingRoomLua)

// waitingRoom admits customers to the stock of one store and product in order
// of arrival, at a rate all replicas share (Flow 07 §§7.3–7.5).
type waitingRoom struct {
	redis                      *redis.Client
	admissions                 int
	interval, inactivity, idle time.Duration
	timeout                    time.Duration

	joined       metric.Int64Counter
	admitted     metric.Int64Counter
	expired      metric.Int64Counter
	depth        metric.Int64Gauge
	waitDuration metric.Float64Histogram
}

// newWaitingRoom reads WAITING_ROOM_* over the defaults of Flow 07. It connects
// like client but never retries: a retry after a lost answer could admit twice,
// and an outage must not keep requests that other products need the places of.
func newWaitingRoom(client *redis.Client) (*waitingRoom, error) {
	w := &waitingRoom{}
	var err error
	if w.admissions, err = config.PositiveInt("WAITING_ROOM_ADMISSIONS", 200); err != nil {
		return nil, err
	}
	for _, v := range []struct {
		name     string
		fallback time.Duration
		dst      *time.Duration
	}{
		{"INTERVAL", time.Second, &w.interval},
		{"INACTIVITY", 10 * time.Second, &w.inactivity},
		{"IDLE_TTL", time.Minute, &w.idle},
		{"TIMEOUT", time.Second, &w.timeout},
	} {
		if *v.dst, err = config.Duration("WAITING_ROOM_"+v.name, v.fallback); err != nil {
			return nil, err
		}
		if *v.dst < time.Millisecond {
			return nil, errors.New("WAITING_ROOM_" + v.name + " must be at least 1ms")
		}
	}
	if w.idle <= w.inactivity {
		return nil, errors.New("WAITING_ROOM_IDLE_TTL must exceed WAITING_ROOM_INACTIVITY")
	}
	if err := w.initMetrics(); err != nil {
		return nil, err
	}
	options := *client.Options()
	options.MaxRetries, options.DialerRetries = -1, 1
	w.redis = redis.NewClient(&options)
	return w, nil
}

func (w *waitingRoom) initMetrics() error {
	meter := otel.Meter("blinkut")
	var err error
	for _, c := range []struct {
		name string
		dst  *metric.Int64Counter
	}{
		{"waiting_room.joined", &w.joined},
		{"waiting_room.admitted", &w.admitted},
		{"waiting_room.expired", &w.expired},
	} {
		if *c.dst, err = meter.Int64Counter(c.name); err != nil {
			return err
		}
		(*c.dst).Add(context.Background(), 0)
	}
	if w.depth, err = meter.Int64Gauge("waiting_room.depth"); err != nil {
		return err
	}
	w.waitDuration, err = meter.Float64Histogram("waiting_room.wait.duration", metric.WithUnit("s"), waitingRoomBuckets)
	return err
}

func (w *waitingRoom) close() error { return w.redis.Close() }

// queued refuses a request that has to wait its turn.
type queued struct{ position int }

func (*queued) Error() string { return "WAITING_ROOM" }

func (q *queued) respond(c fiber.Ctx) error {
	c.Set("Retry-After", strconv.Itoa(waitingRetryAfter))
	return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
		"code": "WAITING_ROOM", "message": "You are currently in the waiting room.",
		"position": q.position, "retry_after": waitingRetryAfter,
	})
}

// admit returns nil if the customer may try the stock now, *queued with their
// place if not, and errWaitingRoomUnavailable if Redis cannot tell.
func (w *waitingRoom) admit(ctx context.Context, storeID, productID string, userID uuid.UUID) error {
	timed, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	// IDs are opaque. Escaping leaves the separator to the key.
	room := "waiting:" + url.QueryEscape(storeID) + ":" + url.QueryEscape(productID)
	vals, err := waitingRoomScript.Run(timed, w.redis,
		[]string{room + ":queue", room + ":expiry", room + ":sequence", room + ":capacity", room + ":joined", waitingRoomsKey},
		userID.String(), w.admissions, w.interval.Milliseconds(), w.inactivity.Milliseconds(), w.idle.Milliseconds(),
	).Int64Slice()
	if err != nil || len(vals) != 4 {
		telemetry.Logger(ctx).Warn("waiting room unavailable", "error", err)
		return errWaitingRoomUnavailable
	}
	position, joinedNew, expiredCount, waitMS := vals[0], vals[1], vals[2], vals[3]
	if expiredCount > 0 {
		w.expired.Add(ctx, expiredCount)
	}
	if joinedNew > 0 {
		w.joined.Add(ctx, joinedNew)
	}
	if position > 0 {
		return &queued{position: int(position)}
	}
	w.admitted.Add(ctx, 1)
	if waitMS >= 0 {
		w.waitDuration.Record(ctx, float64(waitMS)/1000.0)
	}
	return nil
}

// recordDepth reports the total number of live queued customers across all
// waiting rooms in Redis. Every replica reports this global count, so
// dashboards must take the maximum across replicas.
func (w *waitingRoom) recordDepth(ctx context.Context) {
	depth, err := w.measureDepth(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("waiting room depth check failed", "error", err)
		}
		return
	}
	w.depth.Record(ctx, depth)
}

func (w *waitingRoom) measureDepth(ctx context.Context) (int64, error) {
	timed, cancel := context.WithTimeout(ctx, min(w.timeout, 5*time.Second))
	defer cancel()
	rooms, err := w.redis.SMembers(timed, waitingRoomsKey).Result()
	if err != nil {
		return 0, err
	}
	if len(rooms) == 0 {
		return 0, nil
	}
	now, err := w.redis.Time(timed).Result()
	if err != nil {
		return 0, err
	}
	minScore := "(" + strconv.FormatInt(now.UnixMilli(), 10)
	pipe := w.redis.Pipeline()
	counts := make([]*redis.IntCmd, len(rooms))
	exists := make([]*redis.IntCmd, len(rooms))
	for i, key := range rooms {
		counts[i] = pipe.ZCount(timed, key, minScore, "+inf")
		exists[i] = pipe.Exists(timed, key)
	}
	if _, err := pipe.Exec(timed); err != nil {
		return 0, err
	}
	var total int64
	for i, key := range rooms {
		total += counts[i].Val()
		if exists[i].Val() == 0 {
			w.dropAbsentRoom(timed, key)
		}
	}
	return total, nil
}

// dropAbsentRoom removes a room from waiting:rooms only if its expiry key still
// does not exist when the transaction commits, so a concurrent arrival is never dropped.
func (w *waitingRoom) dropAbsentRoom(ctx context.Context, expiryKey string) {
	err := w.redis.Watch(ctx, func(tx *redis.Tx) error {
		n, err := tx.Exists(ctx, expiryKey).Result()
		if err != nil || n > 0 {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.SRem(ctx, waitingRoomsKey, expiryKey)
			return nil
		})
		return err
	}, expiryKey)
	if err != nil && !errors.Is(err, redis.TxFailedErr) && ctx.Err() == nil {
		slog.Warn("waiting room cleanup failed", "error", err)
	}
}
