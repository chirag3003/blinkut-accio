package main

import (
	"errors"
	"strconv"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/resilience"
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
	errInsufficientStock   = &rejection{status: 409, code: "INSUFFICIENT_STOCK"}
	errReservationConflict = &rejection{status: 409, code: "RESERVATION_CONFLICT"}
	errReservationExpired  = &rejection{status: 409, code: "RESERVATION_EXPIRED"}
	errReservationReleased = &rejection{status: 409, code: "RESERVATION_RELEASED"}
	errReservationNotDue   = &rejection{status: 409, code: "RESERVATION_NOT_DUE"}
	errIdempotencyConflict = &rejection{status: 409, code: "IDEMPOTENCY_CONFLICT"}
	errPriceChanged        = &rejection{status: 409, code: "PRICE_CHANGED"}
	errProductInactive     = &rejection{status: 409, code: "PRODUCT_INACTIVE"}
	errPriceSyncPending    = &rejection{status: 503, code: "PRICE_SYNC_PENDING", retryAfter: 1}
)

func respondError(c fiber.Ctx, err error) error {
	// Discovery being off says nothing about the rest of Inventory, so the
	// Gateway's circuit must not count it.
	if errors.Is(err, geodiscovery.ErrRedis) || errors.Is(err, geodiscovery.ErrIndex) {
		telemetry.Logger(c.Context()).Warn("reservation discovery unavailable", "error", err)
		return resilience.FeatureOff(c)
	}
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
