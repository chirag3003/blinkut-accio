package main

import (
	"context"

	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type inventoryAudit struct {
	TakenAt pgtype.Timestamptz `json:"taken_at"`
	Pairs   []*pairAudit       `json:"pairs"` // One for each pair asked for, in that order.
}

type pairAudit struct {
	StoreID        string             `json:"store_id"`
	ProductID      string             `json:"product_id"`
	Stock          *stockAudit        `json:"stock"` // Null if there is no stock row.
	LiveUnits      int64              `json:"live_units"`
	ConfirmedUnits int64              `json:"confirmed_units"`
	Reservations   []reservationAudit `json:"reservations"`
}

type stockAudit struct {
	TotalStocked int64 `json:"total_stocked"`
	Available    int64 `json:"available"`
	Reserved     int64 `json:"reserved"`
	Sold         int64 `json:"sold"`
	Version      int64 `json:"version"`
}

type reservationAudit struct {
	ID        pgtype.UUID        `json:"id"`
	UserID    pgtype.UUID        `json:"user_id"`
	Qty       int64              `json:"qty"`
	Status    string             `json:"status"`
	CreatedAt pgtype.Timestamptz `json:"created_at"`
	ExpiresAt pgtype.Timestamptz `json:"expires_at"`
	OrderID   pgtype.UUID        `json:"order_id"`
}

// auditInventory reads the stock rows and every reservation ever made of them.
func auditInventory(ctx context.Context, pool *pgxpool.Pool, pairs []pair) (inventoryAudit, error) {
	var out inventoryAudit
	stores, products := make([]string, len(pairs)), make([]string, len(pairs))
	found := make(map[pair]*pairAudit, len(pairs))
	for i, p := range pairs {
		stores[i], products[i] = p.storeID, p.productID
		if found[p] == nil {
			found[p] = &pairAudit{StoreID: p.storeID, ProductID: p.productID, Reservations: []reservationAudit{}}
			out.Pairs = append(out.Pairs, found[p])
		}
	}
	snapshot := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, pool, snapshot, func(tx pgx.Tx) (err error) {
		q := inventorydb.New(tx)
		if out.TakenAt, err = q.AuditTime(ctx); err != nil {
			return err
		}
		stocks, err := q.AuditStocks(ctx, inventorydb.AuditStocksParams{StoreIds: stores, ProductIds: products})
		if err != nil {
			return err
		}
		for _, s := range stocks {
			p := found[pair{s.StoreID, s.ProductID}]
			p.Stock = &stockAudit{TotalStocked: s.TotalStocked, Available: s.Available, Reserved: s.Reserved, Sold: s.Sold, Version: s.Version}
			p.LiveUnits, p.ConfirmedUnits = s.LiveUnits, s.ConfirmedUnits
		}
		reservations, err := q.AuditReservations(ctx, inventorydb.AuditReservationsParams{StoreIds: stores, ProductIds: products})
		if err != nil {
			return err
		}
		for _, r := range reservations {
			p := found[pair{r.StoreID, r.ProductID}]
			p.Reservations = append(p.Reservations, reservationAudit{
				ID: r.ID, UserID: r.UserID, Qty: r.Qty, Status: r.Status,
				CreatedAt: r.CreatedAt, ExpiresAt: r.ExpiresAt, OrderID: r.OrderID,
			})
		}
		return nil
	})
	return out, err
}
