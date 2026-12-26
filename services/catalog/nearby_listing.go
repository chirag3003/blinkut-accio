package main

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

// Location listings leave store_id null when no serviceable store has stock.
// Explicit-store listings always identify the requested store.
type nearbyProduct struct {
	catalogProduct
	StoreID *string `json:"store_id"`
}

type nearbyProductListing struct {
	Serviceable bool            `json:"serviceable"`
	Products    []nearbyProduct `json:"products"`
	Pagination  *pagination     `json:"pagination,omitempty"`
}

// parseCoordinate reports false unless lat and lng are both present and valid.
func parseCoordinate(query map[string]string) (geodiscovery.Coordinate, bool) {
	lat, latErr := strconv.ParseFloat(query["lat"], 64)
	lng, lngErr := strconv.ParseFloat(query["lng"], 64)
	at := geodiscovery.Coordinate{Latitude: lat, Longitude: lng}
	return at, latErr == nil && lngErr == nil && at.Valid()
}

func (h *catalogHandler) nearbyProducts(index *storeIndex, threshold int64, defaultSize, maxSize int, timeout time.Duration) fiber.Handler {
	discover := geodiscovery.New(index.client, index.maxRadiusM)
	return func(c fiber.Ctx) error {
		query := c.Queries()
		at, valid := parseCoordinate(query)
		options, err := parseListingOptions(query, defaultSize, maxSize)
		if !valid || err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
		}
		if options.page == 0 {
			options.page, options.limit = 1, defaultSize
		}
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()

		candidates, err := index.candidates(ctx, discover, at)
		if err != nil {
			return resilience.FeatureOff(c)
		}
		listing, err := h.svc.listNearbyProducts(ctx, candidates, threshold, options)
		if err != nil {
			telemetry.Logger(ctx).Error("nearby listing failed", "error", err)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		return c.JSON(listing)
	}
}

func (s *catalogService) listNearbyProducts(ctx context.Context, candidates []geodiscovery.Candidate, threshold int64, options listingOptions) (nearbyProductListing, error) {
	out := nearbyProductListing{Serviceable: len(candidates) > 0, Products: []nearbyProduct{}}
	if !out.Serviceable {
		return out, nil
	}
	ids := make([]string, len(candidates))
	for i, candidate := range candidates {
		ids[i] = candidate.StoreID
	}
	metadata, err := s.cache.Products(ctx)
	if err != nil {
		return out, err
	}
	stocks, err := s.cache.Stock(ctx, ids, slices.Collect(maps.Keys(metadata)))
	if err != nil {
		return out, err
	}

	// Keep the first store known to have stock, else the first whose stock is
	// unknown, else a sold-out product with no store.
	products := []catalogProduct{}
	for id, product := range metadata {
		if !options.matchesMetadata(product) {
			continue
		}
		product.Description = nil // Listings do not show it.
		if located, sold := nearestStock(ids, stocks, id, threshold); sold {
			located.productMetadata = product
			products = append(products, located)
		}
	}
	products, out.Pagination = options.apply(products)
	for _, product := range products {
		nearby := nearbyProduct{catalogProduct: product}
		if product.StoreID != "" {
			nearby.StoreID = &product.StoreID
		}
		out.Products = append(out.Products, nearby)
	}
	return out, nil
}

// nearestStock returns the best availability of one product at stores, nearest
// first, with the store to suggest. sold is false if no store sells it.
func nearestStock(storeIDs []string, stocks map[string]storeStock, productID string, threshold int64) (best catalogProduct, sold bool) {
	for _, storeID := range storeIDs {
		level, sells := stocks[storeID].Levels[productID]
		if !sells {
			continue
		}
		state, remaining := stockAvailability(level, threshold)
		if sold && preference(best.Availability) >= preference(state) {
			continue
		}
		sold = true
		best = catalogProduct{Availability: state, RemainingQty: remaining}
		if preference(state) > 0 {
			best.StoreID = storeID
		}
	}
	return best, sold
}

// preference ranks which store to suggest for a product.
func preference(availability string) int {
	switch availability {
	case "OUT_OF_STOCK":
		return 0
	case "UNKNOWN":
		return 1
	}
	return 2
}
