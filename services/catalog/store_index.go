package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/service"
	"blinkut/internal/telemetry"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const geoLockKey = "lock:geo:rebuild"

type storeIndex struct {
	client               *redis.Client
	pool                 *pgxpool.Pool
	maxRadiusM           int
	lease, timeout, poll time.Duration
	recover              chan struct{}
	lookup               time.Duration
}

func newStoreIndex(r *service.Resources) (*storeIndex, error) {
	maxRadiusM, err := geodiscovery.MaxRadiusM()
	if err != nil {
		return nil, err
	}
	lease, err := config.Duration("GEO_REBUILD_LEASE", 30*time.Second)
	if err != nil {
		return nil, err
	}
	timeout, err := config.Duration("GEO_REBUILD_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, err
	}
	poll, err := config.Duration("GEO_REVISION_INTERVAL", time.Second)
	if err != nil {
		return nil, err
	}
	// Well inside PROXY_TIMEOUT: a hung Redis must be answered as discovery
	// being unavailable, not look to the Gateway like a dead Catalog.
	lookup, err := config.Duration("GEO_LOOKUP_TIMEOUT", time.Second)
	if err != nil {
		return nil, err
	}
	return &storeIndex{
		lookup: lookup,
		client: r.Redis, pool: r.Pools["background"], maxRadiusM: maxRadiusM,
		lease: lease, timeout: timeout, poll: poll, recover: make(chan struct{}, 1),
	}, nil
}

// candidates looks up the stores serving at, asking for a rebuild if the index
// cannot be trusted.
func (s *storeIndex) candidates(ctx context.Context, discover *geodiscovery.Discovery, at geodiscovery.Coordinate) ([]geodiscovery.Candidate, error) {
	ctx, cancel := context.WithTimeout(ctx, s.lookup)
	defer cancel()
	candidates, err := discover.Candidates(ctx, at)
	if errors.Is(err, geodiscovery.ErrIndex) {
		s.requestRecovery()
	}
	return candidates, err
}

func (s *storeIndex) requestRecovery() {
	select {
	case s.recover <- struct{}{}:
	default:
	}
}

func (s *storeIndex) run(ctx context.Context) {
	ticker := time.NewTicker(s.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refresh(ctx, false)
		case <-s.recover:
			s.refresh(ctx, true)
		}
	}
}

//go:embed scripts/check_store_index.lua
var checkStoreIndexLua string

var checkStoreIndex = redis.NewScript(checkStoreIndexLua)

// refresh checks only the seed revision and the key shapes during normal
// operation. Seed advances the revision in PostgreSQL even if Catalog is down.
func (s *storeIndex) refresh(parent context.Context, force bool) {
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	if err := s.refreshIfNeeded(ctx, force); err != nil && parent.Err() == nil {
		telemetry.Logger(ctx).Warn("store index refresh failed", "error", err)
	}
}

func (s *storeIndex) refreshIfNeeded(ctx context.Context, force bool) error {
	if !force {
		revision, err := catalogdb.New(s.pool).ReadStoreIndexRevision(ctx)
		if err != nil {
			return err
		}
		current, err := checkStoreIndex.RunRO(ctx, s.client,
			[]string{geodiscovery.StoresKey, geodiscovery.MetadataKey}, strconv.FormatInt(revision, 10)).Int()
		if err != nil || current == 1 {
			return err
		}
	}
	return s.rebuild(ctx)
}

//go:embed scripts/publish_store_index.lua
var publishStoreIndexLua string

var publishStoreIndex = redis.NewScript(publishStoreIndexLua)

var discardStoreIndex = redis.NewScript(`
redis.call("DEL", KEYS[2], KEYS[3])
if redis.call("GET", KEYS[1]) == ARGV[1] then redis.call("DEL", KEYS[1]) end
return 1
`)

func (s *storeIndex) rebuild(ctx context.Context) error {
	token := uuid.NewString()
	acquired, err := s.client.SetNX(ctx, geoLockKey, token, s.lease).Result()
	if err != nil || !acquired {
		return err
	}
	geo, metadata := geodiscovery.StoresKey+":"+token, geodiscovery.MetadataKey+":"+token
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
		defer cancel()
		// Even if cleanup is interrupted, the temporary keys and lease expire.
		_ = discardStoreIndex.Run(cleanup, s.client, []string{geoLockKey, geo, metadata}, token).Err()
	}()

	revision, stores, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	if err := s.stage(ctx, geo, metadata, revision, stores); err != nil {
		return err
	}
	published, err := publishStoreIndex.Run(ctx, s.client,
		[]string{geoLockKey, geo, metadata, geodiscovery.StoresKey, geodiscovery.MetadataKey},
		token, len(stores)+1).Int()
	if err != nil {
		return err
	}
	if published == 0 {
		return errors.New("store index lease expired or staged keys are incomplete")
	}
	return nil
}

func (s *storeIndex) snapshot(ctx context.Context) (int64, []catalogdb.ListIndexedStoresRow, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback(ctx)
	q := catalogdb.New(tx)
	revision, err := q.ReadStoreIndexRevision(ctx)
	if err != nil {
		return 0, nil, err
	}
	stores, err := q.ListIndexedStores(ctx)
	if err != nil {
		return 0, nil, err
	}
	return revision, stores, tx.Commit(ctx)
}

func (s *storeIndex) stage(ctx context.Context, geo, metadata string, revision int64, stores []catalogdb.ListIndexedStoresRow) error {
	locations := make([]*redis.GeoLocation, 0, len(stores)+1)
	fields := make([]any, 0, 2*(len(stores)+1))
	// An empty Redis hash or sorted set does not exist. The reserved empty ID
	// keeps both keys present for a healthy empty snapshot and carries its revision.
	locations = append(locations, &redis.GeoLocation{Name: ""})
	fields = append(fields, "", strconv.FormatInt(revision, 10))
	for _, store := range stores {
		at := geodiscovery.Coordinate{Latitude: store.Latitude, Longitude: store.Longitude}
		if store.ID == "" || !at.Valid() || store.ServiceRadiusM < 0 || int(store.ServiceRadiusM) > s.maxRadiusM {
			return fmt.Errorf("invalid store index row for %q", store.ID)
		}
		value, err := json.Marshal(struct {
			Radius int32 `json:"radius"`
			Active bool  `json:"active"`
		}{Radius: store.ServiceRadiusM, Active: store.IsActive})
		if err != nil {
			return err
		}
		locations = append(locations, &redis.GeoLocation{Name: store.ID, Latitude: store.Latitude, Longitude: store.Longitude})
		fields = append(fields, store.ID, value)
	}
	var added, written *redis.IntCmd
	_, err := s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		added = pipe.GeoAdd(ctx, geo, locations...)
		written = pipe.HSet(ctx, metadata, fields...)
		pipe.PExpire(ctx, geo, s.lease)
		pipe.PExpire(ctx, metadata, s.lease)
		return nil
	})
	if err == nil && (added.Val() != int64(len(locations)) || written.Val() != int64(len(locations))) {
		return errors.New("store index staging did not write the whole snapshot")
	}
	return err
}
