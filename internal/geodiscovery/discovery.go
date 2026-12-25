// Package geodiscovery reads Catalog's shared Redis store index.
package geodiscovery

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"blinkut/internal/config"

	"github.com/redis/go-redis/v9"
)

const (
	StoresKey    = "geo:stores"
	MetadataKey  = "geo:store_metadata"
	MaxLatitude  = 85.05112878
	earthRadiusM = 6372797.560856 // Redis GEO's spherical Earth radius.
)

var (
	ErrCoordinates = errors.New("invalid coordinates")
	ErrIndex       = errors.New("missing or corrupt geographical index")
	ErrRedis       = errors.New("geographical index Redis unavailable")
)

type Coordinate struct {
	Latitude, Longitude float64
}

func (c Coordinate) Valid() bool {
	return c.Latitude >= -MaxLatitude && c.Latitude <= MaxLatitude &&
		c.Longitude >= -180 && c.Longitude <= 180
}

type Candidate struct {
	StoreID   string
	DistanceM float64
	RadiusM   float64
}

func MaxRadiusM() (int, error) {
	radius, err := config.PositiveInt("GEO_MAX_RADIUS_M", 10000)
	if err == nil && radius > math.MaxInt32 {
		return 0, errors.New("GEO_MAX_RADIUS_M exceeds the supported range")
	}
	return radius, err
}

type Discovery struct {
	client     *redis.Client
	maxRadiusM int
}

func New(client *redis.Client, maxRadiusM int) *Discovery {
	return &Discovery{client: client, maxRadiusM: maxRadiusM}
}

//go:embed candidates.lua
var candidatesLua string

var candidatesScript = redis.NewScript(candidatesLua)

// Candidates returns all active, serviceable stores, sorted by unrounded
// distance and then store ID. ErrIndex asks the caller to notify Catalog;
// ErrRedis means Redis could not be reached or could not serve the lookup.
// A successful empty slice is a healthy index with no serviceable stores.
func (d *Discovery) Candidates(ctx context.Context, at Coordinate) ([]Candidate, error) {
	if !at.Valid() {
		return nil, ErrCoordinates
	}
	rows, err := candidatesScript.RunRO(ctx, d.client, []string{StoresKey, MetadataKey},
		at.Longitude, at.Latitude, d.maxRadiusM).Slice()
	if errors.Is(err, redis.Nil) {
		return nil, ErrIndex
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRedis, err)
	}
	out := make([]Candidate, 0, len(rows))
	for _, row := range rows {
		candidate, active, err := decodeCandidate(at, row, float64(d.maxRadiusM))
		if err != nil {
			return nil, err
		}
		if active && candidate.DistanceM <= candidate.RadiusM {
			out = append(out, candidate)
		}
	}
	slices.SortFunc(out, func(a, b Candidate) int {
		return cmp.Or(cmp.Compare(a.DistanceM, b.DistanceM), cmp.Compare(a.StoreID, b.StoreID))
	})
	return out, nil
}

func decodeCandidate(at Coordinate, value any, maxRadiusM float64) (Candidate, bool, error) {
	row, ok := value.([]any)
	if !ok || len(row) != 4 {
		return Candidate{}, false, ErrIndex
	}
	id, _ := row[0].(string)
	lng, _ := row[1].(string)
	lat, _ := row[2].(string)
	raw, _ := row[3].(string)
	longitude, lngErr := strconv.ParseFloat(lng, 64)
	latitude, latErr := strconv.ParseFloat(lat, 64)
	origin := Coordinate{Latitude: latitude, Longitude: longitude}
	var metadata struct {
		Radius *float64 `json:"radius"`
		Active *bool    `json:"active"`
	}
	if id == "" || lngErr != nil || latErr != nil || !origin.Valid() ||
		json.Unmarshal([]byte(raw), &metadata) != nil || metadata.Radius == nil || metadata.Active == nil ||
		*metadata.Radius < 0 || *metadata.Radius > maxRadiusM {
		return Candidate{}, false, ErrIndex
	}
	return Candidate{StoreID: id, DistanceM: distance(at, origin), RadiusM: *metadata.Radius}, *metadata.Active, nil
}

func distance(a, b Coordinate) float64 {
	// GEOSEARCH's WITHDIST rounds on the wire. Use the decoded GEO coordinates
	// and Redis's distance formula to compare against the radius before rounding.
	const radians = math.Pi / 180
	aLat, bLat := a.Latitude*radians, b.Latitude*radians
	sinLng := math.Sin((b.Longitude - a.Longitude) * radians / 2)
	sinLat := math.Sin((bLat - aLat) / 2)
	h := sinLat*sinLat + math.Cos(aLat)*math.Cos(bLat)*sinLng*sinLng
	return 2 * earthRadiusM * math.Asin(math.Sqrt(min(1, h)))
}
