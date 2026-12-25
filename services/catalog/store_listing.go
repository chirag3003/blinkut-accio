package main

import (
	"context"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgtype"
)

// productMetadata is what catalog:products holds for one product.
type productMetadata struct {
	ID           string      `json:"id"`
	Name         string      `json:"name"`
	Brand        *string     `json:"brand"`
	Description  *string     `json:"description,omitempty"`
	Quantity     float64     `json:"quantity"`
	Unit         string      `json:"unit"`
	MRP          int64       `json:"mrp"`
	SellingPrice int64       `json:"selling_price"`
	PriceVersion int64       `json:"price_version"`
	CategoryID   pgtype.UUID `json:"category_id"`
	ImageURL     *string     `json:"image_url"`
	IsFlashSale  bool        `json:"is_flash_sale"`
}

type catalogProduct struct {
	productMetadata
	Availability string `json:"availability"`
	RemainingQty *int64 `json:"remaining_qty,omitempty"`
	StoreID      string `json:"store_id"`
}

type storeProductListing struct {
	Serviceable bool             `json:"serviceable"`
	Products    []catalogProduct `json:"products"`
	Pagination  *pagination      `json:"pagination,omitempty"`
}

func (h *catalogHandler) storeProducts(threshold int64, defaultSize, maxSize int, timeout time.Duration) fiber.Handler {
	return func(c fiber.Ctx) error {
		storeID, err := url.PathUnescape(c.Params("storeId"))
		if err != nil || !validStoreID(storeID) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
		}
		options, err := parseListingOptions(c.Queries(), defaultSize, maxSize)
		if err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
		}
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		defer cancel()
		listing, err := h.svc.listStoreProducts(ctx, storeID, threshold, options)
		if err != nil {
			telemetry.Logger(ctx).Error("store listing failed", "error", err)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		return c.JSON(listing)
	}
}

func validStoreID(id string) bool {
	return id != "" && !strings.ContainsRune(id, 0)
}

func (s *catalogService) listStoreProducts(ctx context.Context, storeID string, threshold int64, options listingOptions) (storeProductListing, error) {
	products, err := s.cache.Products(ctx)
	if err != nil {
		return storeProductListing{}, err
	}
	stocks, err := s.cache.Stock(ctx, []string{storeID}, slices.Collect(maps.Keys(products)))
	if err != nil {
		return storeProductListing{}, err
	}
	stock := stocks[storeID]
	out := storeProductListing{Serviceable: stock.Active, Products: make([]catalogProduct, 0, len(stock.Levels))}
	for id, level := range stock.Levels {
		product, active := products[id]
		if !active || !options.matchesMetadata(product) {
			continue
		}
		state, remaining := stockAvailability(level.Available, threshold)
		if options.inStock != nil && *options.inStock != (state != "OUT_OF_STOCK") {
			continue
		}
		product.Description = nil // Listings do not show it.
		out.Products = append(out.Products, catalogProduct{
			productMetadata: product, Availability: state, RemainingQty: remaining, StoreID: storeID,
		})
	}
	slices.SortFunc(out.Products, options.compareProducts)
	if options.page > 0 {
		out.Products, out.Pagination = options.paginate(out.Products)
	}
	return out, nil
}

func stockAvailability(qty, threshold int64) (string, *int64) {
	switch {
	case qty <= 0:
		return "OUT_OF_STOCK", nil
	case qty <= threshold:
		return "LOW_STOCK", &qty
	default:
		return "IN_STOCK", nil
	}
}
