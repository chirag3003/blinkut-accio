package events

import (
	"time"

	"github.com/google/uuid"
)

const (
	RoutingStockAdjusted       = "stock.adjusted"
	RoutingReservationReleased = "reservation.released"
	QuantityIncreased          = "QUANTITY_INCREASED"
	QuantityDecreased          = "QUANTITY_DECREASED"
	MigrationSource            = "MIGRATION_SOURCE"
	MigrationDestination       = "MIGRATION_DESTINATION"
)

type StockAdjustedData struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	Reason        string    `json:"reason"`
	QuantityDelta int64     `json:"quantity_delta"`
	AvailableQty  int64     `json:"available_qty"`
}

func NewStockAdjusted(storeID, productID string, version int64, data StockAdjustedData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("StockAdjusted", storeID, productID, version, correlationID, occurredAt, data)
}

type ReservationReleasedData struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	Qty           int64     `json:"qty"`
	AvailableQty  int64     `json:"available_qty"`
}

func NewReservationReleased(storeID, productID string, version int64, id uuid.UUID, qty, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("ReservationReleased", storeID, productID, version, correlationID, occurredAt, ReservationReleasedData{
		ReservationID: id,
		Qty:           qty,
		AvailableQty:  availableQty,
	})
}
