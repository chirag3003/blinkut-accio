package main

import (
	"context"
	"errors"
	"time"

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

type reserveResponse struct {
	ReservationID uuid.UUID `json:"reservation_id"`
}

type reserver struct {
	pool   *pgxpool.Pool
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
	if req.StoreID == nil {
		return res, errAllocationUnavailable
	}
	attempt := func(q *inventorydb.Queries) error {
		if err := idem.lock(ctx, q); err != nil {
			return err
		}
		if replayed, err := idem.replay(ctx, q, &res); replayed || err != nil {
			return err
		}
		id, err := s.holdAtStore(ctx, q, userID, *req.StoreID, req)
		if err != nil {
			return err
		}
		res = reserveResponse{ReservationID: id}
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

// holdAtStore returns the customer's matching live hold or creates one.
func (s *reserver) holdAtStore(ctx context.Context, q *inventorydb.Queries, userID uuid.UUID, storeID string, req reserveRequest) (uuid.UUID, error) {
	for {
		// An existing hold comes first: a retry must find it even when the
		// stock is gone or the price has moved on.
		hold, err := lockLiveReservation(ctx, q, userID, req.ProductID)
		if err == nil {
			// Flow 04 §4.7: an overdue hold is never reusable. Until it is
			// expired it still occupies the customer's slot.
			if hold.Overdue {
				return uuid.Nil, &overdueHold{id: hold.ID.Bytes}
			}
			if hold.Status != "ACTIVE" || hold.StoreID != storeID || hold.Qty != req.Qty {
				return uuid.Nil, errReservationConflict
			}
			return hold.ID.Bytes, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, err
		}

		// Refuses most bad prices before any stock lock is taken.
		price, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return uuid.Nil, err
		}
		id, claimed, err := claimReservation(ctx, q, newReservation{
			UserID: userID, StoreID: storeID, ProductID: req.ProductID, Qty: req.Qty,
			UnitPrice: price.SellingPrice, PriceVersion: price.Version, TTL: s.ttl,
		})
		if err != nil {
			return uuid.Nil, err
		}
		if !claimed {
			continue // A concurrent request won the slot. Judge its hold.
		}
		stock, err := reserveStock(ctx, q, storeID, req.ProductID, req.Qty)
		if err != nil {
			return uuid.Nil, err
		}
		// Setup may have changed the price and the stock while the debit waited.
		// It commits both under the stock lock now held, so this read is final.
		current, err := currentPrice(ctx, q, req.ProductID, req.PriceVersion)
		if err != nil {
			return uuid.Nil, err
		}
		if current.Version != price.Version {
			if err := repriceReservation(ctx, q, id, current); err != nil {
				return uuid.Nil, err
			}
		}
		return id, insertStockReservedOutbox(ctx, q, storeID, req.ProductID, stock, id, req.Qty, telemetry.CorrelationID(ctx), time.Now())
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
