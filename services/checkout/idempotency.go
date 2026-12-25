package main

import (
	"crypto/sha256"
	"encoding/json"

	"github.com/google/uuid"
)

const (
	keyStatusProcessing = "PROCESSING"
	keyStatusCompleted  = "COMPLETED"
)

// checkoutFingerprint hashes the canonical validated checkout request
// independently of JSON whitespace or formatting.
func checkoutFingerprint(reservationID uuid.UUID) []byte {
	raw, _ := json.Marshal(struct {
		ReservationID uuid.UUID `json:"reservation_id"`
	}{ReservationID: reservationID})
	sum := sha256.Sum256(raw)
	return sum[:]
}
