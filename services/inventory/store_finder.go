package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// storeFinder resolves a location to stores through Catalog's Redis index, so
// it keeps working while Catalog is down.
type storeFinder struct {
	index      *geodiscovery.Discovery
	rebuildURL string
	secret     string
	http       *http.Client
}

func newStoreFinder(r *service.Resources) (*storeFinder, error) {
	maxRadiusM, err := geodiscovery.MaxRadiusM()
	if err != nil {
		return nil, err
	}
	timeout, err := config.Duration("GEO_NOTIFY_TIMEOUT", time.Second)
	if err != nil {
		return nil, err
	}
	rebuildURL := strings.TrimRight(r.Config.CatalogURL, "/") + "/internal/geo/rebuild"
	if u, err := url.Parse(rebuildURL); err != nil || u.Host == "" {
		return nil, errors.New("invalid CATALOG_URL")
	}
	return &storeFinder{
		index:      geodiscovery.New(r.Redis, maxRadiusM),
		rebuildURL: rebuildURL,
		secret:     r.Config.InternalSecrets["inventory"],
		http:       &http.Client{Timeout: timeout},
	}, nil
}

func (f *storeFinder) close() { f.http.CloseIdleConnections() }

// serving returns the stores that deliver to a location, nearest first. A
// missing index is reported to Catalog. Every error means nothing is known, so
// the caller must change nothing.
func (f *storeFinder) serving(ctx context.Context, at geodiscovery.Coordinate) ([]string, error) {
	candidates, err := f.index.Candidates(ctx, at)
	if err != nil {
		if errors.Is(err, geodiscovery.ErrIndex) {
			if notifyErr := f.requestRebuild(ctx); notifyErr != nil {
				telemetry.Logger(ctx).Warn("store index rebuild request failed", "error", notifyErr)
			}
		}
		return nil, err
	}
	stores := make([]string, len(candidates))
	for i, candidate := range candidates {
		stores[i] = candidate.StoreID
	}
	return stores, nil
}

func (f *storeFinder) requestRebuild(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.rebuildURL, nil)
	if err != nil {
		return err
	}
	auth.SetInternalHeaders(req, "inventory", f.secret)
	req.Header.Set(telemetry.CorrelationHeader, telemetry.CorrelationID(ctx))
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := f.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("catalog answered %d", resp.StatusCode)
	}
	return nil
}
