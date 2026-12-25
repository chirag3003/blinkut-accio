package main

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

type category struct {
	ID       string  `json:"id"`
	Name     string  `json:"name"`
	ImageURL *string `json:"image_url"`
}

func (h *catalogHandler) categories(timeout time.Duration) fiber.Handler {
	return func(c fiber.Ctx) error {
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()
		byID, err := h.svc.cache.Categories(ctx)
		if err != nil {
			telemetry.Logger(ctx).Error("category listing failed", "error", err)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		categories := slices.SortedFunc(maps.Values(byID), func(a, b category) int {
			return cmp.Or(cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)), cmp.Compare(a.ID, b.ID))
		})
		if categories == nil {
			categories = []category{}
		}
		return c.JSON(fiber.Map{"categories": categories})
	}
}
