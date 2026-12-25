package main

import (
	"context"
	"net/url"
	"slices"
	"strings"
	"time"

	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgtype"
)

type catalogProduct struct {
	ID           string      `json:"id"`
	Name         string      `json:"name"`
	Brand        *string     `json:"brand"`
	Quantity     float64     `json:"quantity"`
	Unit         string      `json:"unit"`
	MRP          int64       `json:"mrp"`
	SellingPrice int64       `json:"selling_price"`
	PriceVersion int64       `json:"price_version"`
	CategoryID   pgtype.UUID `json:"category_id"`
	ImageURL     *string     `json:"image_url"`
	IsFlashSale  bool        `json:"is_flash_sale"`
	Availability string      `json:"availability"`
	RemainingQty *int64      `json:"remaining_qty,omitempty"`
	StoreID      string      `json:"store_id"`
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
	q := catalogdb.New(s.pool)
	rows, err := q.ListStoreProducts(ctx, storeID)
	if err != nil {
		return storeProductListing{}, err
	}
	out := storeProductListing{Serviceable: true, Products: make([]catalogProduct, 0, len(rows))}
	if len(rows) == 0 {
		out.Serviceable, err = q.ActiveStoreExists(ctx, storeID)
		if err != nil {
			return storeProductListing{}, err
		}
	}
	for _, row := range rows {
		if !options.matchesMetadata(row) {
			continue
		}
		state, remaining := stockAvailability(row.AvailableQty, threshold)
		if options.inStock != nil && *options.inStock != (state != "OUT_OF_STOCK") {
			continue
		}
		out.Products = append(out.Products, catalogProduct{
			ID: row.ID, Name: row.Name, Brand: textPtr(row.Brand), Quantity: row.Quantity, Unit: row.Unit,
			MRP: row.Mrp, SellingPrice: row.SellingPrice, PriceVersion: row.PriceVersion,
			CategoryID: row.CategoryID, ImageURL: textPtr(row.ImageUrl), IsFlashSale: row.IsFlashSale,
			Availability: state, RemainingQty: remaining, StoreID: storeID,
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
