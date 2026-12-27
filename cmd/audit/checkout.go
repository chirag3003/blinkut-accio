package main

import (
	"context"

	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// checkoutAudit lists the rows as they are; the report joins them by ID. The
// row types mirror the queries' and only add the JSON names.
type checkoutAudit struct {
	TakenAt  pgtype.Timestamptz `json:"taken_at"`
	Orders   []orderAudit       `json:"orders"`
	Attempts []attemptAudit     `json:"attempts"`
	Payments []paymentAudit     `json:"payments"`
	Refunds  []refundAudit      `json:"refunds"`
	Inbox    []inboxAudit       `json:"inbox"`
	Events   []eventAudit       `json:"events"`
}

type orderAudit struct {
	ID                  pgtype.UUID        `json:"id"`
	UserID              pgtype.UUID        `json:"user_id"`
	ReservationID       pgtype.UUID        `json:"reservation_id"`
	Status              string             `json:"status"`
	CurrentAttemptID    pgtype.UUID        `json:"current_attempt_id"`
	FulfillingAttemptID pgtype.UUID        `json:"fulfilling_attempt_id"`
	StoreID             pgtype.Text        `json:"store_id"`
	ProductID           pgtype.Text        `json:"product_id"`
	Qty                 pgtype.Int8        `json:"qty"`
	Amount              pgtype.Int8        `json:"amount"`
	CreatedAt           pgtype.Timestamptz `json:"created_at"`
	ConfirmedAt         pgtype.Timestamptz `json:"confirmed_at"`
}

type attemptAudit struct {
	ID                pgtype.UUID        `json:"id"`
	OrderID           pgtype.UUID        `json:"order_id"`
	ReservationID     pgtype.UUID        `json:"reservation_id"`
	AttemptNumber     int32              `json:"attempt_number"`
	ProviderPaymentID pgtype.Text        `json:"payment_id"`
	PaymentStatus     string             `json:"payment_status"`
	RefundStatus      string             `json:"refund_status"`
	Amount            pgtype.Int8        `json:"amount"`
	PaymentDeadline   pgtype.Timestamptz `json:"payment_deadline"`
	CreatedAt         pgtype.Timestamptz `json:"created_at"`
}

type paymentAudit struct {
	PaymentID        string             `json:"payment_id"`
	PaymentAttemptID pgtype.UUID        `json:"payment_attempt_id"`
	OrderID          pgtype.UUID        `json:"order_id"`
	Amount           int64              `json:"amount"`
	Scenario         string             `json:"scenario"`
	Status           string             `json:"status"`
	CreatedAt        pgtype.Timestamptz `json:"created_at"`
	ResolvesAt       pgtype.Timestamptz `json:"resolves_at"`
}

type refundAudit struct {
	RefundID  string `json:"refund_id"`
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
	Status    string `json:"status"`
}

type inboxAudit struct {
	EventID          string `json:"event_id"`
	EventType        string `json:"event_type"`
	OrderID          string `json:"order_id"`
	PaymentAttemptID string `json:"payment_attempt_id"`
	PaymentID        string `json:"payment_id"`
	Status           string `json:"status"`
}

type eventAudit struct {
	OrderID   string `json:"order_id"`
	EventType string `json:"event_type"`
}

// auditCheckout reads the orders of the pairs and of the reservations that
// Inventory listed for them, with everything about their money.
func auditCheckout(ctx context.Context, pool *pgxpool.Pool, inventory inventoryAudit) (out checkoutAudit, err error) {
	var stores, products []string
	var reservations []pgtype.UUID
	for _, p := range inventory.Pairs {
		stores, products = append(stores, p.StoreID), append(products, p.ProductID)
		for _, r := range p.Reservations {
			reservations = append(reservations, r.ID)
		}
	}
	snapshot := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err = pgx.BeginTxFunc(ctx, pool, snapshot, func(tx pgx.Tx) (err error) {
		q := checkoutdb.New(tx)
		if out.TakenAt, err = q.AuditTime(ctx); err != nil {
			return err
		}
		orders, err := q.AuditOrders(ctx, checkoutdb.AuditOrdersParams{ReservationIds: reservations, StoreIds: stores, ProductIds: products})
		if err != nil {
			return err
		}
		ids, texts := make([]pgtype.UUID, len(orders)), make([]string, len(orders))
		for i, o := range orders {
			ids[i], texts[i] = o.ID, o.ID.String()
		}
		attempts, err := q.AuditAttempts(ctx, ids)
		if err != nil {
			return err
		}
		payments, err := q.AuditPayments(ctx, ids)
		if err != nil {
			return err
		}
		refunds, err := q.AuditRefunds(ctx, ids)
		if err != nil {
			return err
		}
		inbox, err := q.AuditInbox(ctx, texts)
		if err != nil {
			return err
		}
		events, err := q.AuditEvents(ctx, texts)
		out.Orders = listed(orders, func(r checkoutdb.AuditOrdersRow) orderAudit { return orderAudit(r) })
		out.Attempts = listed(attempts, func(r checkoutdb.AuditAttemptsRow) attemptAudit { return attemptAudit(r) })
		out.Payments = listed(payments, func(r checkoutdb.AuditPaymentsRow) paymentAudit { return paymentAudit(r) })
		out.Refunds = listed(refunds, func(r checkoutdb.AuditRefundsRow) refundAudit { return refundAudit(r) })
		out.Inbox = listed(inbox, func(r checkoutdb.AuditInboxRow) inboxAudit { return inboxAudit(r) })
		out.Events = listed(events, func(r checkoutdb.AuditEventsRow) eventAudit { return eventAudit(r) })
		return err
	})
	return out, err
}

// listed converts rows. It never returns nil: an empty list says that there was
// nothing, and a missing one that nobody looked.
func listed[R, T any](rows []R, convert func(R) T) []T {
	out := make([]T, len(rows))
	for i, r := range rows {
		out[i] = convert(r)
	}
	return out
}
