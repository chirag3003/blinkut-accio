package main

import (
	"context"
	"time"

	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/gofiber/fiber/v3"
)

type locality struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	City      string  `json:"city"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

func (h *catalogHandler) locations(timeout time.Duration) fiber.Handler {
	return func(c fiber.Ctx) error {
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()
		rows, err := catalogdb.New(h.svc.pool).ListLocalities(ctx)
		if err != nil {
			telemetry.Logger(ctx).Error("locality listing failed", "error", err)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		locations := make([]locality, 0, len(rows))
		for _, row := range rows {
			locations = append(locations, locality(row))
		}
		return c.JSON(fiber.Map{"locations": locations})
	}
}
