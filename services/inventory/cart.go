package main

import (
	"math/big"
	"time"

	"blinkut/internal/auth"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type cartHandler struct {
	pool, critical *pgxpool.Pool
	stores         *storeFinder
}

type cartItem struct {
	ReservationID   uuid.UUID  `json:"reservation_id"`
	ProductID       string     `json:"product_id"`
	StoreID         string     `json:"store_id"`
	Name            string     `json:"name"`
	ImageURL        *string    `json:"image_url,omitempty"`
	Qty             int64      `json:"qty"`
	UnitPrice       int64      `json:"unit_price"`
	Subtotal        *big.Int   `json:"subtotal"`
	Status          string     `json:"status"`
	ExpiresAt       time.Time  `json:"expires_at"`
	PaymentDeadline *time.Time `json:"payment_deadline,omitempty"`
}

type cartResponse struct {
	Items         []cartItem `json:"items"`
	TotalItems    int        `json:"total_items"`
	TotalQuantity *big.Int   `json:"total_quantity"`
	TotalAmount   *big.Int   `json:"total_amount"`
	Currency      string     `json:"currency"`
	ServerTime    time.Time  `json:"server_time"`
}

// customerID is safe after RequireCustomer, which verifies sub is a UUID.
func customerID(c fiber.Ctx) uuid.UUID {
	claims, _ := auth.ClaimsFromContext(c.Context())
	id, _ := uuid.Parse(claims.Sub)
	return id
}

func (h *cartHandler) read(c fiber.Ctx) error {
	rows, err := inventorydb.New(h.pool).ListCartReservations(c.Context(), pgUUID(customerID(c)))
	if err != nil {
		return respondError(c, err)
	}

	cart := cartResponse{
		Items:         make([]cartItem, 0, len(rows)),
		TotalItems:    len(rows),
		TotalQuantity: new(big.Int),
		TotalAmount:   new(big.Int),
		Currency:      "INR",
		ServerTime:    time.Now().UTC(),
	}
	for _, row := range rows {
		// Per-line prices and quantities are int64; products and sums need not be.
		qty := big.NewInt(row.Qty)
		item := cartItem{
			ReservationID: row.ID.Bytes,
			ProductID:     row.ProductID,
			StoreID:       row.StoreID,
			Name:          row.Name,
			Qty:           row.Qty,
			UnitPrice:     row.UnitPrice,
			Subtotal:      new(big.Int).Mul(qty, big.NewInt(row.UnitPrice)),
			Status:        row.Status,
			ExpiresAt:     row.ExpiresAt.Time.UTC(),
		}
		if row.ImageUrl.Valid {
			item.ImageURL = &row.ImageUrl.String
		}
		if row.Status == "PAYMENT_PENDING" {
			deadline := row.PaymentDeadline.Time.UTC()
			item.PaymentDeadline = &deadline
		}
		cart.Items = append(cart.Items, item)
		cart.TotalQuantity.Add(cart.TotalQuantity, qty)
		cart.TotalAmount.Add(cart.TotalAmount, item.Subtotal)
		cart.ServerTime = row.ServerTime.Time.UTC()
	}
	return c.JSON(cart)
}
