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
	pool   *pgxpool.Pool
	stores *storeFinder
	room   *waitingRoom
	ttl    time.Duration
	keyTTL time.Duration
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
		targets = []string{""} // An existing hold is still judged.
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
	return res, err
}

// reserveAdmitted passes the waiting room of target, if needed, before the
// transaction (ADR 0001). The need is confirmed inside the transaction: the
// customer's hold may have ended since, and then they queue like anyone else.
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

// errNotAdmitted rolls back a new flash hold that skipped the waiting room.
var errNotAdmitted = errors.New("not admitted")

// reserveAt commits a hold at target, or returns the customer's existing one.
func (s *reserver) reserveAt(ctx context.Context, userID uuid.UUID, target string, stores []string, idem idempotentRequest, req reserveRequest, admitted bool) (res reserveResponse, err error) {
	attempt := func(q *inventorydb.Queries) error {
		if err := idem.lock(ctx, q); err != nil {
			return err
		}
		if replayed, err := idem.replay(ctx, q, &res); replayed || err != nil {
			return err
		}
		held, err := s.holdAtStore(ctx, q, userID, target, stores, req, admitted)
		if err != nil {
			return err
		}
		res = reserveResponse{ReservationID: held.id}
		if req.StoreID == nil {
			expiresAt := held.expiresAt.UTC()
			res.StoreID, res.ExpiresAt = held.storeID, &expiresAt
		}
		return idem.save(ctx, q, res, s.keyTTL)
	}
	for {
		err = withTx(ctx, s.pool, attempt)
		var overdue *overdueHold
		if !errors.As(err, &overdue) {
			return res, err
		}
		// Committed on its own, so the old hold expires even if the
		// replacement is refused.
		err = withTx(ctx, s.pool, func(q *inventorydb.Queries) error {
			return expireReservation(ctx, q, overdue.id, true)
		})
		if err != nil {
			return res, err
		}
	}
}

// overdueHold rolls a reserve back so that the hold in its way expires first.
type overdueHold struct{ id uuid.UUID }

func (*overdueHold) Error() string { return "overdue reservation" }

type heldReservation struct {
	id        uuid.UUID
	storeID   string
	expiresAt time.Time
}

// holdAtStore returns the customer's matching live hold, which may be at any of
// stores, or creates one at target. An empty target has nothing to sell.
func (s *reserver) holdAtStore(ctx context.Context, q *inventorydb.Queries, userID uuid.UUID, target string, stores []string, req reserveRequest, admitted bool) (held heldReservation, err error) {
	for {
		// An existing hold comes first: a retry must find it even when the
		// stock is gone or the price has moved on.
		hold, err := lockLiveReservation(ctx, q, userID, req.ProductID)
		if err == nil {
			// Flow 04 §4.7: an overdue hold is never reusable. Until it is
			// expired it still occupies the customer's slot.
			if hold.Overdue {
				return held, &overdueHold{id: hold.ID.Bytes}
			}
			if hold.Status != "ACTIVE" || hold.Qty != req.Qty || !slices.Contains(stores, hold.StoreID) {
				return held, errReservationConflict
			}
			return heldReservation{id: hold.ID.Bytes, storeID: hold.StoreID, expiresAt: hold.ExpiresAt.Time}, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return held, err
		}
		if target == "" {
			return held, errInsufficientStock
		}

		// Refuses most bad prices before any stock lock is taken.
		price, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return held, err
		}
		if price.IsFlashSale && !admitted {
			return held, errNotAdmitted
		}
		id, expiresAt, claimed, err := claimReservation(ctx, q, newReservation{
			UserID: userID, StoreID: target, ProductID: req.ProductID, Qty: req.Qty,
			UnitPrice: price.SellingPrice, PriceVersion: price.Version, TTL: s.ttl,
		})
		if err != nil {
			return held, err
		}
		if !claimed {
			continue // A concurrent request won the slot. Judge its hold.
		}
		stock, err := reserveStock(ctx, q, target, req.ProductID, req.Qty)
		if err != nil {
			return held, err
		}
		// Setup may have changed the price and the stock while the debit waited.
		// It commits both under the stock lock now held, so this read is final.
		current, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return held, err
		}
		if current.Version != price.Version {
			if err := repriceReservation(ctx, q, id, current); err != nil {
				return held, err
			}
		}
		held = heldReservation{id: id, storeID: target, expiresAt: expiresAt}
		return held, insertStockReservedOutbox(ctx, q, target, req.ProductID, stock, id, req.Qty, telemetry.CorrelationID(ctx), time.Now())
	}
}

// currentPrice returns the projected price if a new hold may use it.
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
