package main

import (
	"blinkut/internal/telemetry"
	"errors"
	"strings"

	"blinkut/internal/auth"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

const maxIdempotencyKeyBytes = 255

func (s *reserver) handle(c fiber.Ctx) error {
	userID, _ := auth.CustomerFromContext(c.Context())
	var req reserveRequest
	body := c.Body()
	key := c.Get("Idempotency-Key")
	if err := service.DecodeStrictJSON(body, &req); err != nil || service.HasNullField(body) || !req.valid() || len(key) > maxIdempotencyKeyBytes || !service.Storable(key) {
		return respondError(c, service.ErrInvalidRequest)
	}
	res, err := s.reserve(c.Context(), userID, key, req)
	var wait *queued
	if errors.As(err, &wait) {
		return wait.respond(c)
	}
	if err != nil {
		return respondError(c, err)
	}
	telemetry.Annotate(c.Context(), "reservation_id", res.ReservationID)
	return c.JSON(res)
}

func (r reserveRequest) valid() bool {
	byStore := r.StoreID != nil && r.Latitude == nil && r.Longitude == nil && validID(*r.StoreID)
	byLocation := r.StoreID == nil && r.Latitude != nil && r.Longitude != nil && r.location().Valid()
	return (byStore || byLocation) && validID(r.ProductID) && r.Qty > 0
}

// location is only meaningful for a request with both coordinates.
func (r reserveRequest) location() geodiscovery.Coordinate {
	return geodiscovery.Coordinate{Latitude: *r.Latitude, Longitude: *r.Longitude}
}

func validID(id string) bool {
	return strings.TrimSpace(id) != "" && service.Storable(id)
}
