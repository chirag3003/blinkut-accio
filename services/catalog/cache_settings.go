package main

import (
	"errors"
	"time"

	"blinkut/internal/config"
)

type cacheSettings struct {
	productSoft, productHard   time.Duration
	categorySoft, categoryHard time.Duration
	stockTTLMin, stockTTLMax   time.Duration
	// timeout bounds one Redis operation, fillTimeout a whole load.
	timeout, fillTimeout, invalidateInterval time.Duration
}

// loadCacheSettings reads CATALOG_CACHE_* with Flow 03 §3.7's lifetimes.
func loadCacheSettings() (cacheSettings, error) {
	var s cacheSettings
	for _, setting := range []struct {
		name     string
		fallback time.Duration
		dst      *time.Duration
	}{
		{"PRODUCT_SOFT_TTL", 5 * time.Minute, &s.productSoft},
		{"PRODUCT_HARD_TTL", 6 * time.Minute, &s.productHard},
		{"CATEGORY_SOFT_TTL", 30 * time.Minute, &s.categorySoft},
		{"CATEGORY_HARD_TTL", 35 * time.Minute, &s.categoryHard},
		{"STOCK_TTL_MIN", 8 * time.Second, &s.stockTTLMin},
		{"STOCK_TTL_MAX", 10 * time.Second, &s.stockTTLMax},
		{"TIMEOUT", 250 * time.Millisecond, &s.timeout},
		{"FILL_TIMEOUT", 3 * time.Second, &s.fillTimeout},
		{"INVALIDATE_INTERVAL", 100 * time.Millisecond, &s.invalidateInterval},
	} {
		d, err := config.Duration("CATALOG_CACHE_"+setting.name, setting.fallback)
		if err != nil {
			return s, err
		}
		*setting.dst = d
	}
	switch {
	case s.productSoft > s.productHard || s.categorySoft > s.categoryHard:
		return s, errors.New("catalog cache soft lifetimes must not exceed hard lifetimes")
	case s.stockTTLMin > s.stockTTLMax:
		return s, errors.New("CATALOG_CACHE_STOCK_TTL_MIN must not exceed CATALOG_CACHE_STOCK_TTL_MAX")
	// A stock refill that outlived a newer entry's lifetime could write the
	// older value it had read back into the empty field.
	case s.fillTimeout >= s.stockTTLMin:
		return s, errors.New("CATALOG_CACHE_FILL_TIMEOUT must be shorter than CATALOG_CACHE_STOCK_TTL_MIN")
	}
	return s, nil
}
