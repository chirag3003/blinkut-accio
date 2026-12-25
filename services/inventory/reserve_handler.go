package main

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"blinkut/internal/auth"
	"blinkut/internal/geodiscovery"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

const maxIdempotencyKeyBytes = 255

func (s *reserver) handle(c fiber.Ctx) error {
	claims, _ := auth.ClaimsFromContext(c.Context())
	userID, err := uuid.Parse(claims.Sub)
	if err != nil {
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
	}
	var req reserveRequest
	body := c.Body()
	key := c.Get("Idempotency-Key")
	if err := decodeStrictJSON(body, &req); err != nil || hasNullField(body) || !req.valid() || len(key) > maxIdempotencyKeyBytes || !storable(key) {
		return respondError(c, errInvalidRequest)
	}
	res, err := s.reserve(c.Context(), userID, key, req)
	var wait *queued
	if errors.As(err, &wait) {
		return wait.respond(c)
	}
	if err != nil {
		return respondError(c, err)
	}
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

// hasNullField catches fields sent as null, which decode as if omitted. The
// contract allows null for none, and a null coordinate is still a selector.
func hasNullField(object []byte) bool {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(object, &fields); err != nil {
		return true
	}
	for _, value := range fields {
		if string(value) == "null" {
			return true
		}
	}
	return false
}

func validID(id string) bool {
	return strings.TrimSpace(id) != "" && storable(id)
}

// storable reports whether PostgreSQL accepts s as TEXT.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
