package main

import (
	"errors"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/resilience"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

var (
	errReservationNotFound = &service.Rejection{Status: 404, Code: "RESERVATION_NOT_FOUND"}
	errInsufficientStock   = &service.Rejection{Status: 409, Code: "INSUFFICIENT_STOCK"}
	errReservationConflict = &service.Rejection{Status: 409, Code: "RESERVATION_CONFLICT"}
	errReservationExpired  = &service.Rejection{Status: 409, Code: "RESERVATION_EXPIRED"}
	errReservationReleased = &service.Rejection{Status: 409, Code: "RESERVATION_RELEASED"}
	errReservationNotDue   = &service.Rejection{Status: 409, Code: "RESERVATION_NOT_DUE"}
	errIdempotencyConflict = &service.Rejection{Status: 409, Code: "IDEMPOTENCY_CONFLICT"}
	errPriceChanged        = &service.Rejection{Status: 409, Code: "PRICE_CHANGED"}
	errProductInactive     = &service.Rejection{Status: 409, Code: "PRODUCT_INACTIVE"}
	errPriceSyncPending    = &service.Rejection{Status: 503, Code: "PRICE_SYNC_PENDING", RetryAfter: 1}
)

func respondError(c fiber.Ctx, err error) error {
	// Discovery being off says nothing about the rest of Inventory, so the
	// Gateway's circuit must not count it.
	if errors.Is(err, geodiscovery.ErrRedis) || errors.Is(err, geodiscovery.ErrIndex) {
		telemetry.Logger(c.Context()).Warn("reservation discovery unavailable", "error", err)
		return resilience.FeatureOff(c)
	}
	return service.RespondError(c, err)
}
