package main

import (
	"context"
	"net/url"
	"strings"
	"time"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

type productDetails struct {
	productMetadata
	// Nil, and so absent, when the request names no location.
	*productLocation
}

// productLocation is one product's availability at the selected coordinates.
type productLocation struct {
	Serviceable  bool    `json:"serviceable"`
	Availability string  `json:"availability,omitempty"`
	RemainingQty *int64  `json:"remaining_qty,omitempty"`
	StoreID      *string `json:"store_id"`
}

func (h *catalogHandler) productDetails(index *storeIndex, threshold int64, timeout time.Duration) fiber.Handler {
	discover := geodiscovery.New(index.client, index.maxRadiusM)
	return func(c fiber.Ctx) error {
		id, err := url.PathUnescape(c.Params("id"))
		query := c.Queries()
		_, hasLat := query["lat"]
		_, hasLng := query["lng"]
		located := hasLat || hasLng
		at, valid := parseCoordinate(query)
		if err != nil || id == "" || strings.ContainsRune(id, 0) || (located && !valid) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
		}
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()

		unavailable := func(err error) error {
			telemetry.Logger(ctx).Error("product details failed", "error", err)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		products, err := h.svc.cache.Products(ctx)
		if err != nil {
			return unavailable(err)
		}
		product, active := products[id]
		if !active {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"code": "PRODUCT_NOT_FOUND"})
		}
		out := productDetails{productMetadata: product}
		if located {
			candidates, err := index.candidates(ctx, discover, at)
			if err != nil {
				telemetry.Logger(ctx).Warn("product discovery unavailable", "error", err)
				return resilience.FeatureOff(c)
			}
			if out.productLocation, err = h.svc.locateProduct(ctx, candidates, id, threshold); err != nil {
				return unavailable(err)
			}
		}
		return c.JSON(out)
	}
}

// locateProduct suggests a candidate as the nearby listing does: the nearest
// known to have stock, else the nearest whose stock is unknown.
func (s *catalogService) locateProduct(ctx context.Context, candidates []geodiscovery.Candidate, productID string, threshold int64) (*productLocation, error) {
	out := &productLocation{Serviceable: len(candidates) > 0}
	if !out.Serviceable {
		return out, nil
	}
	ids := make([]string, len(candidates))
	for i, candidate := range candidates {
		ids[i] = candidate.StoreID
	}
	stocks, err := s.cache.Stock(ctx, ids, []string{productID})
	if err != nil {
		return nil, err
	}
	out.Availability = "OUT_OF_STOCK"
	for _, id := range ids {
		level, sold := stocks[id].Levels[productID]
		if !sold {
			continue
		}
		state, remaining := stockAvailability(level, threshold)
		if preference(state) > preference(out.Availability) {
			out.Availability, out.RemainingQty, out.StoreID = state, remaining, &id
		}
	}
	if out.StoreID == nil && s.cache.health.view().replacing {
		// The projection may lack a row for the nearest store.
		out.Availability, out.StoreID = stockUnknown, &ids[0]
	}
	return out, nil
}
