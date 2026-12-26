package service

import (
	"errors"
	"strconv"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

// Rejection is an expected refusal. Returned from a transaction it rolls back.
type Rejection struct {
	Status     int
	Code       string
	RetryAfter int // Seconds; 0 omits the header.
}

func (r *Rejection) Error() string { return r.Code }

var (
	ErrInvalidRequest = &Rejection{Status: 400, Code: "INVALID_REQUEST"}
	ErrUnauthorized   = &Rejection{Status: 401, Code: "UNAUTHORIZED"}
)

// RespondError answers with err's Rejection. Any other error is logged and
// answered with 503.
func RespondError(c fiber.Ctx, err error) error {
	var r *Rejection
	if !errors.As(err, &r) {
		telemetry.Logger(c.Context()).Error("request failed", "route", c.Route().Path, "error", err)
		r = &Rejection{Status: 503, Code: "SERVICE_UNAVAILABLE"}
	}
	if r.RetryAfter > 0 {
		c.Set("Retry-After", strconv.Itoa(r.RetryAfter))
	}
	return c.Status(r.Status).JSON(fiber.Map{"code": r.Code})
}
