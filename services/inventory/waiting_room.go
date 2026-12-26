package main

import (
	"context"
	_ "embed"
	"errors"
	"net/url"
	"strconv"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// waitingRetryAfter is how many seconds a queued customer waits to ask again.
const waitingRetryAfter = 1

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
	options := *client.Options()
	options.MaxRetries, options.DialerRetries = -1, 1
	w.redis = redis.NewClient(&options)
	return w, nil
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
	position, err := waitingRoomScript.Run(timed, w.redis,
		[]string{room + ":queue", room + ":expiry", room + ":sequence", room + ":capacity"},
		userID.String(), w.admissions, w.interval.Milliseconds(), w.inactivity.Milliseconds(), w.idle.Milliseconds(),
	).Int()
	if err != nil {
		telemetry.Logger(ctx).Warn("waiting room unavailable", "error", err)
		return errWaitingRoomUnavailable
	}
	if position > 0 {
		return &queued{position: position}
	}
	return nil
}
