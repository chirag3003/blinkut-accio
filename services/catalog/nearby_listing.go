package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"blinkut/internal/geodiscovery"
	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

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

		candidates, err := discover.Candidates(ctx, at)
		if errors.Is(err, geodiscovery.ErrIndex) {
			index.requestRecovery()
		}
		if err != nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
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
	health := s.cache.health.view()
	rows, err := catalogdb.New(s.pool).ListNearbyProducts(ctx, ids)
	if err != nil {
		return out, err
	}

	// Rows arrive in candidate order. Keep the first store known to have stock,
	// else the first whose stock is unknown, else a sold-out product with no
	// store.
	selected := make(map[string]catalogProduct)
	for _, row := range rows {
		level := stockLevel{Available: row.AvailableQty, Version: row.Version,
			Unknown: health.unknown(row.StoreID, row.ID, row.Version)}
		if row.Version == 0 && !level.Unknown {
			continue // Marked after this view was read.
		}
		state, remaining := stockAvailability(level, threshold)
		if current, seen := selected[row.ID]; seen && preference(current.Availability) >= preference(state) {
			continue
		}
		metadata := productMetadata{
			ID: row.ID, Name: row.Name, Brand: textPtr(row.Brand), Quantity: row.Quantity, Unit: row.Unit,
			MRP: row.Mrp, SellingPrice: row.SellingPrice, PriceVersion: row.PriceVersion,
			CategoryID: row.CategoryID, ImageURL: textPtr(row.ImageUrl), IsFlashSale: row.IsFlashSale,
		}
		if !options.matchesMetadata(metadata) {
			continue
		}
		product := catalogProduct{productMetadata: metadata}
		product.Availability, product.RemainingQty = state, remaining
		if preference(state) > 0 {
			product.StoreID = row.StoreID
		}
		selected[row.ID] = product
	}
	products := make([]catalogProduct, 0, len(selected))
	for _, product := range selected {
		products = append(products, product)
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
