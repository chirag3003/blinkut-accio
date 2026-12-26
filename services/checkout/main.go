package main

import (
	"context"

	"blinkut/internal/dlq"
	"blinkut/internal/projector"
	"blinkut/internal/service"

	"github.com/jackc/pgx/v5"
)

func main() {
	if dlq.Run("checkout", map[string]dlq.Source{
		"outbox":   dlq.Outbox("checkout"),
		"consumer": dlq.Consumer("checkout", reservationConsumerName, "DEAD_LETTER", replayReservation),
		"webhook_dispatch": dlq.Job(pgx.Identifier{"checkout", "mock_webhook_deliveries"}, dlq.ID,
			"event_type", "PENDING", "delivered_at IS NULL"),
		"webhook_inbox": dlq.Job(pgx.Identifier{"checkout", "webhook_inbox"}, dlq.EventText,
			"event_type", "RECEIVED", "processed_at IS NULL"),
	}) {
		return
	}
	service.Main("checkout", service.HTTP(registerRoutes))
}

func replayReservation(ctx context.Context, tx pgx.Tx, raw []byte) (string, error) {
	contradictions, err := newContradictionCounter()
	if err != nil {
		return "", err
	}
	batch := &reservationBatch{contradictions: contradictions}
	rejection, err := projector.ApplyOne(ctx, tx, batch, raw)
	if err == nil {
		batch.Observe(ctx) // It only flags contradictions.
	}
	return rejection, err
}
