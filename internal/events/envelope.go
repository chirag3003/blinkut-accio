// Package events holds the event contracts shared by producers and consumers.
package events

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const (
	SchemaVersion = 1

	RoutingStockInitialized   = "stock.initialized"
	RoutingStockReplenished   = "stock.replenished"
	RoutingStockReserved      = "stock.reserved"
	RoutingStockConfirmed     = "stock.confirmed"
	RoutingReservationExpired = "reservation.expired"
	RoutingProductUpdated     = "product.updated"
	RoutingOrderCreated       = "order.created"
	RoutingOrderConfirmed     = "order.confirmed"
	RoutingPaymentFailed      = "payment.failed"
	RoutingOrderExpired       = "order.expired"
	RoutingOrderCancelled     = "order.cancelled"
	RoutingRefundInitiated    = "refund.initiated"
	RoutingRefundCompleted    = "refund.completed"
)

type Envelope struct {
	EventID          uuid.UUID       `json:"event_id"`
	EventType        string          `json:"event_type"`
	SchemaVersion    int             `json:"schema_version"`
	Producer         string          `json:"producer"`
	AggregateType    string          `json:"aggregate_type"`
	AggregateID      json.RawMessage `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	CorrelationID    string          `json:"correlation_id"`
	CausationID      *uuid.UUID      `json:"causation_id"`
	OccurredAt       string          `json:"occurred_at"`
	Data             json.RawMessage `json:"data"`
}

type StockKey struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
}

type StockInitializedData struct {
	AvailableQty int64 `json:"available_qty"`
}

type StockReservedData struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	Qty           int64     `json:"qty"`
	AvailableQty  int64     `json:"available_qty"`
}

type ReservationExpiredData struct {
	ReservationID uuid.UUID `json:"reservation_id"`
	Qty           int64     `json:"qty"`
	AvailableQty  int64     `json:"available_qty"`
}

type ProductUpdatedData struct {
	Name         string  `json:"name"`
	Brand        *string `json:"brand"`
	ImageURL     *string `json:"image_url"`
	Quantity     float64 `json:"quantity"`
	Unit         string  `json:"unit"`
	SellingPrice int64   `json:"selling_price"`
	IsActive     bool    `json:"is_active"`
	IsFlashSale  bool    `json:"is_flash_sale"`
}

type OrderEventData struct {
	OrderID          uuid.UUID  `json:"order_id"`
	UserID           uuid.UUID  `json:"user_id"`
	ReservationID    uuid.UUID  `json:"reservation_id"`
	StoreID          string     `json:"store_id"`
	ProductID        string     `json:"product_id"`
	ProductName      string     `json:"product_name"`
	Qty              int64      `json:"qty"`
	UnitPrice        int64      `json:"unit_price"`
	Amount           int64      `json:"amount"`
	Currency         string     `json:"currency"`
	PaymentAttemptID *uuid.UUID `json:"payment_attempt_id,omitempty"`
	RetryEligible    *bool      `json:"retry_eligible,omitempty"`
	ExpiresAt        *string    `json:"expires_at,omitempty"`
	RefundID         *string    `json:"refund_id,omitempty"`
}

func NewStockInitialized(storeID, productID string, version, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("StockInitialized", storeID, productID, version, correlationID, occurredAt, StockInitializedData{AvailableQty: availableQty})
}

func NewStockReplenished(storeID, productID string, version, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("StockReplenished", storeID, productID, version, correlationID, occurredAt, StockInitializedData{AvailableQty: availableQty})
}

func NewStockReserved(storeID, productID string, version int64, reservationID uuid.UUID, qty, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("StockReserved", storeID, productID, version, correlationID, occurredAt, StockReservedData{
		ReservationID: reservationID,
		Qty:           qty,
		AvailableQty:  availableQty,
	})
}

func NewStockConfirmed(storeID, productID string, version int64, reservationID uuid.UUID, qty, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("StockConfirmed", storeID, productID, version, correlationID, occurredAt, StockReservedData{
		ReservationID: reservationID, Qty: qty, AvailableQty: availableQty,
	})
}

func NewReservationExpired(storeID, productID string, version int64, reservationID uuid.UUID, qty, availableQty int64, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newStockEvent("ReservationExpired", storeID, productID, version, correlationID, occurredAt, ReservationExpiredData{
		ReservationID: reservationID,
		Qty:           qty,
		AvailableQty:  availableQty,
	})
}

func newStockEvent(eventType, storeID, productID string, version int64, correlationID string, occurredAt time.Time, data any) (Envelope, error) {
	aggID, err := json.Marshal(StockKey{StoreID: storeID, ProductID: productID})
	if err != nil {
		return Envelope{}, err
	}
	rawData, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return newEnvelope(eventType, "inventory", "stock", aggID, version, correlationID, occurredAt, rawData), nil
}

func NewProductUpdated(productID string, version int64, data ProductUpdatedData, correlationID string, occurredAt time.Time) (Envelope, error) {
	aggID, err := json.Marshal(productID)
	if err != nil {
		return Envelope{}, err
	}
	rawData, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return newEnvelope("ProductUpdated", "catalog", "product", aggID, version, correlationID, occurredAt, rawData), nil
}

func NewOrderCreated(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("OrderCreated", version, data, correlationID, occurredAt)
}

func NewOrderConfirmed(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("OrderConfirmed", version, data, correlationID, occurredAt)
}

func NewPaymentFailed(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("PaymentFailed", version, data, correlationID, occurredAt)
}

func NewOrderExpired(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("OrderExpired", version, data, correlationID, occurredAt)
}

func NewOrderCancelled(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("OrderCancelled", version, data, correlationID, occurredAt)
}

func NewRefundInitiated(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("RefundInitiated", version, data, correlationID, occurredAt)
}

func NewRefundCompleted(version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	return newOrderEvent("RefundCompleted", version, data, correlationID, occurredAt)
}

func newOrderEvent(eventType string, version int64, data OrderEventData, correlationID string, occurredAt time.Time) (Envelope, error) {
	aggID, err := json.Marshal(data.OrderID.String())
	if err != nil {
		return Envelope{}, err
	}
	rawData, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return newEnvelope(eventType, "checkout", "order", aggID, version, correlationID, occurredAt, rawData), nil
}

func newEnvelope(eventType, producer, aggregateType string, aggregateID json.RawMessage, version int64, correlationID string, occurredAt time.Time, data json.RawMessage) Envelope {
	if correlationID == "" {
		correlationID = uuid.NewString()
	}
	return Envelope{
		EventID:          uuid.New(),
		EventType:        eventType,
		SchemaVersion:    SchemaVersion,
		Producer:         producer,
		AggregateType:    aggregateType,
		AggregateID:      aggregateID,
		AggregateVersion: version,
		CorrelationID:    correlationID,
		OccurredAt:       occurredAt.UTC().Format(time.RFC3339Nano),
		Data:             data,
	}
}
