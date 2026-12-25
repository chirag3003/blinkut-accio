package main

import (
	"errors"
	"strconv"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

// rejection is an expected refusal. Returned from withTx it rolls back.
type rejection struct {
	status     int
	code       string
	retryAfter int // Seconds; 0 omits the header.
}

func (r *rejection) Error() string { return r.code }

var (
	errInvalidRequest      = &rejection{status: 400, code: "INVALID_REQUEST"}
	errReservationNotFound = &rejection{status: 404, code: "RESERVATION_NOT_FOUND"}
	errOrderNotFound       = &rejection{status: 404, code: "ORDER_NOT_FOUND"}
	errIdempotencyConflict = &rejection{status: 409, code: "IDEMPOTENCY_CONFLICT"}
	errCheckoutInProgress  = &rejection{status: 409, code: "CHECKOUT_IN_PROGRESS", retryAfter: 1}
	errReservationExpired  = &rejection{status: 409, code: "RESERVATION_EXPIRED"}
	errReservationReleased = &rejection{status: 409, code: "RESERVATION_RELEASED"}
	errReservationConflict = &rejection{status: 409, code: "RESERVATION_CONFLICT"}
	errOrderNotRetryable   = &rejection{status: 409, code: "ORDER_NOT_RETRYABLE"}
)

var errLeaseLost = errors.New("saga lease lost")

func respondError(c fiber.Ctx, err error) error {
	var r *rejection
	if !errors.As(err, &r) {
		telemetry.Logger(c.Context()).Error("request failed", "route", c.Route().Path, "error", err)
		r = &rejection{status: 503, code: "SERVICE_UNAVAILABLE"}
	}
	if r.retryAfter > 0 {
		c.Set("Retry-After", strconv.Itoa(r.retryAfter))
	}
	return c.Status(r.status).JSON(fiber.Map{"code": r.code})
}
