package main

import (
	"blinkut/internal/service"
	"errors"
)

var (
	errReservationNotFound = &service.Rejection{Status: 404, Code: "RESERVATION_NOT_FOUND"}
	errOrderNotFound       = &service.Rejection{Status: 404, Code: "ORDER_NOT_FOUND"}
	errIdempotencyConflict = &service.Rejection{Status: 409, Code: "IDEMPOTENCY_CONFLICT"}
	errCheckoutInProgress  = &service.Rejection{Status: 409, Code: "CHECKOUT_IN_PROGRESS", RetryAfter: 1}
	errReservationExpired  = &service.Rejection{Status: 409, Code: "RESERVATION_EXPIRED"}
	errReservationReleased = &service.Rejection{Status: 409, Code: "RESERVATION_RELEASED"}
	errReservationConflict = &service.Rejection{Status: 409, Code: "RESERVATION_CONFLICT"}
)

var errLeaseLost = errors.New("saga lease lost")
