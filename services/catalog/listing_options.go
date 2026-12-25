package main

import (
	"cmp"
	"errors"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

type listingOptions struct {
	search, sort       string
	category           *uuid.UUID
	minPrice, maxPrice *int64
	flashSale, inStock *bool
	page, limit        int
}

type pagination struct {
	Page        int  `json:"page"`
	Limit       int  `json:"limit"`
	Total       int  `json:"total"`
	TotalPages  int  `json:"total_pages"`
	HasNext     bool `json:"has_next"`
	HasPrevious bool `json:"has_previous"`
}

func parseListingOptions(query map[string]string, defaultSize, maxSize int) (listingOptions, error) {
	opts := listingOptions{search: strings.ToLower(query["search"]), sort: "name_asc"}
	for name, value := range query {
		switch name {
		case "category_id":
			category, err := uuid.Parse(value)
			if err != nil {
				return opts, err
			}
			opts.category = &category
		case "min_price", "max_price":
			price, err := strconv.ParseInt(value, 10, 64)
			if err != nil || price < 0 {
				return opts, errors.New("invalid price bound")
			}
			if name == "min_price" {
				opts.minPrice = &price
			} else {
				opts.maxPrice = &price
			}
		case "flash_sale", "in_stock":
			flag, err := strconv.ParseBool(value)
			if err != nil {
				return opts, err
			}
			if name == "flash_sale" {
				opts.flashSale = &flag
			} else {
				opts.inStock = &flag
			}
		case "sort":
			switch value {
			case "name_asc", "name_desc", "price_asc", "price_desc", "discount_desc":
				opts.sort = value
			default:
				return opts, errors.New("invalid sort")
			}
		}
	}
	if opts.minPrice != nil && opts.maxPrice != nil && *opts.minPrice > *opts.maxPrice {
		return opts, errors.New("inverted price range")
	}

	page, hasPage := query["page"]
	limit, hasLimit := query["limit"]
	if hasPage || hasLimit {
		opts.page, opts.limit = 1, defaultSize
	}
	if hasPage {
		n, err := strconv.Atoi(page)
		if err != nil || n < 1 {
			return opts, errors.New("invalid page")
		}
		opts.page = n
	}
	if hasLimit {
		n, err := strconv.Atoi(limit)
		if err != nil || n < 1 || n > maxSize {
			return opts, errors.New("invalid limit")
		}
		opts.limit = n
	}
	return opts, nil
}

func (o listingOptions) matchesMetadata(p productMetadata) bool {
	return (o.search == "" || strings.Contains(strings.ToLower(p.Name), o.search) || (p.Brand != nil && strings.Contains(strings.ToLower(*p.Brand), o.search))) &&
		(o.category == nil || (p.CategoryID.Valid && p.CategoryID.Bytes == *o.category)) &&
		(o.minPrice == nil || p.SellingPrice >= *o.minPrice) &&
		(o.maxPrice == nil || p.SellingPrice <= *o.maxPrice) &&
		(o.flashSale == nil || p.IsFlashSale == *o.flashSale)
}

func (o listingOptions) compareProducts(a, b catalogProduct) int {
	var order int
	switch o.sort {
	case "name_asc":
		order = cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	case "name_desc":
		order = cmp.Compare(strings.ToLower(b.Name), strings.ToLower(a.Name))
	case "price_asc":
		order = cmp.Compare(a.SellingPrice, b.SellingPrice)
	case "price_desc":
		order = cmp.Compare(b.SellingPrice, a.SellingPrice)
	case "discount_desc":
		order = compareDiscount(b, a)
	}
	return cmp.Or(order, cmp.Compare(a.ID, b.ID))
}

func compareDiscount(a, b catalogProduct) int {
	// Compare discount fractions exactly, including prices near BIGINT's limit.
	aHi, aLo := bits.Mul64(uint64(a.MRP-a.SellingPrice), uint64(max(1, b.MRP)))
	bHi, bLo := bits.Mul64(uint64(b.MRP-b.SellingPrice), uint64(max(1, a.MRP)))
	return cmp.Or(cmp.Compare(aHi, bHi), cmp.Compare(aLo, bLo))
}

// apply runs the steps both listings share once availability is known: the
// stock filter, the sort, and paging when the request asks for it.
func (o listingOptions) apply(products []catalogProduct) ([]catalogProduct, *pagination) {
	if o.inStock != nil {
		products = slices.DeleteFunc(products, func(p catalogProduct) bool {
			return *o.inStock != (p.Availability == "IN_STOCK" || p.Availability == "LOW_STOCK")
		})
	}
	slices.SortFunc(products, o.compareProducts)
	if o.page == 0 {
		return products, nil
	}
	return o.paginate(products)
}

func (o listingOptions) paginate(products []catalogProduct) ([]catalogProduct, *pagination) {
	total := len(products)
	pages := total / o.limit
	if total%o.limit != 0 {
		pages++
	}
	page := &pagination{
		Page: o.page, Limit: o.limit, Total: total, TotalPages: pages,
		HasNext: o.page < pages, HasPrevious: o.page > 1 && pages > 0,
	}
	if o.page > pages {
		return products[:0], page
	}
	start := (o.page - 1) * o.limit
	return products[start : start+min(o.limit, total-start)], page
}
