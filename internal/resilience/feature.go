package resilience

import (
	"encoding/json"
	"errors"

	"github.com/gofiber/fiber/v3"
)

// A healthy service sometimes answers 503 on purpose: one feature is off while
// the rest of it works, so its callers' circuits must not count the answer
// against the service. It says so either with an error code listed here or,
// where the flows give the public code SERVICE_UNAVAILABLE, by answering with
// FeatureOff. Any other 503 is a failure.
var featureOffCodes = map[string]bool{
	"WAITING_ROOM_UNAVAILABLE": true, // Flow 07 §7.9: only flash admissions stop.
	"PRICE_SYNC_PENDING":       true, // Flow 03: one product's price is on its way.
}

// FeatureOffHeader marks FeatureOff's answer. It is for services only: the
// Gateway removes it before the client sees the response.
const FeatureOffHeader = "X-Feature-Unavailable"

// ErrFeatureOff is a call answered with a deliberate 503.
var ErrFeatureOff = errors.New("feature unavailable")

// FeatureOff answers 503 SERVICE_UNAVAILABLE for a feature that is off.
func FeatureOff(c fiber.Ctx) error {
	c.Set(FeatureOffHeader, "true")
	return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
}

// IsFeatureOff reports whether an answer is a deliberate 503, from its status,
// its FeatureOffHeader and its body.
func IsFeatureOff(status int, header string, body []byte) bool {
	if status != fiber.StatusServiceUnavailable {
		return false
	}
	var answer struct {
		Code string `json:"code"`
	}
	return header != "" || (json.Unmarshal(body, &answer) == nil && featureOffCodes[answer.Code])
}
