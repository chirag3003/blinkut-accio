package telemetry

import (
	"encoding/json"
	"net/http"
)

// OutcomeOK is the outcome of every answer that is not an error.
const OutcomeOK = "OK"

// codes are the error codes the services answer with. An outcome is one of
// these, or one that fallbackCode makes of the status, so that it stays fit to
// label a metric with.
var codes = map[string]bool{
	"ACCOUNT_DISABLED": true, "CHECKOUT_IN_PROGRESS": true, "FORBIDDEN": true, "FORBIDDEN_ORIGIN": true,
	"IDEMPOTENCY_CONFLICT": true, "INSUFFICIENT_STOCK": true, "INVALID_OTP": true, "INVALID_PHONE": true,
	"INVALID_REQUEST": true, "ORDER_NOT_FOUND": true, "OTP_ATTEMPTS_EXCEEDED": true, "PRICE_CHANGED": true,
	"PRICE_SYNC_PENDING": true, "PRODUCT_INACTIVE": true, "PRODUCT_NOT_FOUND": true, "RATE_LIMIT_EXCEEDED": true,
	"RESERVATION_CONFLICT": true, "RESERVATION_EXPIRED": true, "RESERVATION_NOT_DUE": true,
	"RESERVATION_NOT_FOUND": true, "RESERVATION_RELEASED": true, "SERVICE_OVERLOADED": true,
	"SERVICE_UNAVAILABLE": true, "SNAPSHOT_EXPIRED": true, "UNAUTHORIZED": true, "WAITING_ROOM": true,
	"WAITING_ROOM_UNAVAILABLE": true,
}

var statusCodes = map[int]string{
	http.StatusBadRequest: "INVALID_REQUEST", http.StatusUnauthorized: "UNAUTHORIZED",
	http.StatusForbidden: "FORBIDDEN", http.StatusNotFound: "NOT_FOUND",
	http.StatusMethodNotAllowed: "METHOD_NOT_ALLOWED", http.StatusConflict: "CONFLICT",
	http.StatusRequestEntityTooLarge: "PAYLOAD_TOO_LARGE", http.StatusUnsupportedMediaType: "UNSUPPORTED_MEDIA_TYPE",
	http.StatusTooManyRequests: "TOO_MANY_REQUESTS", http.StatusServiceUnavailable: "SERVICE_UNAVAILABLE",
}

// outcome reads the code of an answer from its body, which also gives the
// Gateway the code of a refusal it forwards.
func outcome(status int, body []byte) string {
	if status < http.StatusBadRequest {
		return OutcomeOK
	}
	var answer struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(body, &answer) == nil && codes[answer.Code] {
		return answer.Code
	}
	switch {
	case statusCodes[status] != "":
		return statusCodes[status]
	case status >= http.StatusInternalServerError:
		return "SERVER_ERROR"
	}
	return "CLIENT_ERROR"
}
