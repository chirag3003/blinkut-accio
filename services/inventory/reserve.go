package main

import (
	"context"
	"errors"
	"slices"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const reserveOperation = "reserve"

// reserveRequest names a store or, for automatic allocation, coordinates.
// Omitted fields stay nil because the idempotency fingerprint covers exactly
// what was submitted.
type reserveRequest struct {
	StoreID      *string  `json:"store_id"`
	Latitude     *float64 `json:"latitude"`
	Longitude    *float64 `json:"longitude"`
	ProductID    string   `json:"product_id"`
	Qty          int64    `json:"qty"`
	PriceVersion *int64   `json:"price_version"`
}

// reserveResponse names the store and the deadline only for automatic
// allocation, where the customer did not choose the store.
type reserveResponse struct {
	ReservationID uuid.UUID  `json:"reservation_id"`
	StoreID       string     `json:"store_id,omitempty"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
}

type reserver struct {
	pool    *pgxpool.Pool
	stores  *storeFinder
	room    *waitingRoom
	ttl     time.Duration
	keyTTL  time.Duration
	metrics *inventoryMetrics
}

// reserve runs the request sequence of Flow 04. key is empty if none was sent.
func (s *reserver) reserve(ctx context.Context, userID uuid.UUID, key string, req reserveRequest) (res reserveResponse, err error) {
	idem, err := newIdempotentRequest(userID, reserveOperation, key, req)
	if err != nil {
		return res, err
	}
	if replayed, err := idem.replay(resilience.ReadOnly(ctx), inventorydb.New(s.pool), &res); replayed || err != nil {
		return res, err
	}
	// The stores that may supply the request, nearest first. Resolved before
	// any stock transaction (Flow 04 §4.9).
	var stores []string
	if req.StoreID != nil {
		stores = []string{*req.StoreID}
	} else if stores, err = s.stores.serving(ctx, req.location()); err != nil {
		return res, err
	}
	targets := stores
	if len(targets) == 0 {
		targets = []string{""} // An existing Reservation is still judged.
	}
	needsAdmission, err := inventorydb.New(s.pool).NeedsAdmission(resilience.ReadOnly(ctx),
		inventorydb.NeedsAdmissionParams{ProductID: req.ProductID, UserID: postgres.UUID(userID)})
	if err != nil {
		return res, err
	}
	// Each store gets a transaction of its own, so a refusal is fully rolled
	// back before the next is tried. Only a confirmed shortage moves on.
	for _, target := range targets {
		res, err = s.reserveAdmitted(ctx, userID, target, stores, idem, req, needsAdmission)
		if !errors.Is(err, errInsufficientStock) {
			break
		}
	}
	if errors.Is(err, errInsufficientStock) {
		s.metrics.soldOut.Add(ctx, 1)
	}
	return res, err
}

// reserveAdmitted passes the waiting room of target, if needed, before the
// transaction (ADR 0001). The need is confirmed inside the transaction: the
// reservation may have ended since, and then they queue like anyone else.
func (s *reserver) reserveAdmitted(ctx context.Context, userID uuid.UUID, target string, stores []string, idem idempotentRequest, req reserveRequest, needed bool) (res reserveResponse, err error) {
	if !needed || target == "" {
		res, err = s.reserveAt(ctx, userID, target, stores, idem, req, false)
		if !errors.Is(err, errNotAdmitted) {
			return res, err
		}
	}
	if err := s.room.admit(ctx, target, req.ProductID, userID); err != nil {
		return res, err
	}
	return s.reserveAt(ctx, userID, target, stores, idem, req, true)
}

// errNotAdmitted rolls back a new flash reservation that skipped the waiting room.
var errNotAdmitted = errors.New("not admitted")

// reserveAt commits a reservation at target, or returns the customer's existing one.
func (s *reserver) reserveAt(ctx context.Context, userID uuid.UUID, target string, stores []string, idem idempotentRequest, req reserveRequest, admitted bool) (res reserveResponse, err error) {
	var created bool
	attempt := func(q *inventorydb.Queries) error {
		created = false
		if err := idem.lock(ctx, q); err != nil {
			return err
		}
		if replayed, err := idem.replay(ctx, q, &res); replayed || err != nil {
			return err
		}
		live, isNew, err := s.reserveAtStore(ctx, q, userID, target, stores, req, admitted)
		if err != nil {
			return err
		}
		res = reserveResponse{ReservationID: live.id}
		if req.StoreID == nil {
			expiresAt := live.expiresAt.UTC()
			res.StoreID, res.ExpiresAt = live.storeID, &expiresAt
		}
		if err := idem.save(ctx, q, res, s.keyTTL); err != nil {
			return err
		}
		created = isNew
		return nil
	}
	for {
		err = withTx(ctx, s.pool, attempt)
		if err == nil {
			if created {
				s.metrics.created.Add(ctx, 1)
			}
			return res, nil
		}
		var overdue *overdueReservation
		if !errors.As(err, &overdue) {
			s.metrics.recordStockError(ctx, err)
			return res, err
		}
		// Committed on its own, so the old one expires even if the
		// replacement is refused.
		var expired bool
		err = withTx(ctx, s.pool, func(q *inventorydb.Queries) error {
			expired = false
			var expErr error
			expired, expErr = expireReservationResult(ctx, q, overdue.id, true)
			return expErr
		})
		if err != nil {
			s.metrics.recordStockError(ctx, err)
			return res, err
		}
		if expired {
			s.metrics.expired.Add(ctx, 1)
		}
	}
}

// overdueReservation rolls a reserve back so that the one in its way expires
// first.
type overdueReservation struct{ id uuid.UUID }

func (*overdueReservation) Error() string { return "overdue reservation" }

type liveReservation struct {
	id        uuid.UUID
	storeID   string
	expiresAt time.Time
}

// reserveAtStore returns the customer's matching live reservation, which may be at
// any of
// stores, or creates one at target. An empty target has nothing to sell.
func (s *reserver) reserveAtStore(ctx context.Context, q *inventorydb.Queries, userID uuid.UUID, target string, stores []string, req reserveRequest, admitted bool) (live liveReservation, created bool, err error) {
	for {
		// An existing one comes first: a retry must find it even when the
		// stock is gone or the price has moved on.
		existing, err := lockLiveReservation(ctx, q, userID, req.ProductID)
		if err == nil {
			// Flow 04 §4.7: an overdue reservation is never reusable. Until it is
			// expired it still occupies the customer's slot.
			if existing.Overdue {
				return live, false, &overdueReservation{id: existing.ID.Bytes}
			}
			if existing.Status != "ACTIVE" || existing.Qty != req.Qty || !slices.Contains(stores, existing.StoreID) {
				return live, false, errReservationConflict
			}
			return liveReservation{id: existing.ID.Bytes, storeID: existing.StoreID, expiresAt: existing.ExpiresAt.Time}, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return live, false, err
		}
		if target == "" {
			return live, false, errInsufficientStock
		}

		// Refuses most bad prices before any stock lock is taken.
		price, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return live, false, err
		}
		if price.IsFlashSale && !admitted {
			return live, false, errNotAdmitted
		}
		id, expiresAt, claimed, err := claimReservation(ctx, q, newReservation{
			UserID: userID, StoreID: target, ProductID: req.ProductID, Qty: req.Qty,
			UnitPrice: price.SellingPrice, PriceVersion: price.Version, TTL: s.ttl,
		})
		if err != nil {
			return live, false, err
		}
		if !claimed {
			continue // A concurrent request won the slot. Judge its reservation.
		}
		stock, err := reserveStock(ctx, q, target, req.ProductID, req.Qty)
		if err != nil {
			return live, false, err
		}
		// Setup may have changed the price and the stock while the debit waited.
		// It commits both under the stock lock now held, so this read is final.
		current, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return live, false, err
		}
		if current.Version != price.Version {
			if err := repriceReservation(ctx, q, id, current); err != nil {
				return live, false, err
			}
		}
		live = liveReservation{id: id, storeID: target, expiresAt: expiresAt}
		return live, true, insertStockReservedOutbox(ctx, q, target, req.ProductID, stock, id, req.Qty, telemetry.CorrelationID(ctx), time.Now())
	}
}

// currentPrice returns the projected price if a new reservation may use it.
func currentPrice(ctx context.Context, q *inventorydb.Queries, productID string, observed *int64) (inventorydb.GetReservationPriceRow, error) {
	price, err := q.GetReservationPrice(ctx, productID)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return price, errPriceSyncPending
	case err != nil:
		return price, err
	case observed != nil && *observed > price.Version:
		return price, errPriceSyncPending // The projection is stale, its active flag included.
	case !price.IsActive:
		return price, errProductInactive
	case observed != nil && *observed < price.Version:
		return price, errPriceChanged
	}
	return price, nil
}
