package main

import (
	"context"

	"blinkut/internal/dlq"
	"blinkut/internal/projector"
	"blinkut/internal/service"

	"github.com/jackc/pgx/v5"
)

func main() {
	if dlq.Run("inventory", map[string]dlq.Source{
		"outbox":   dlq.Outbox("inventory"),
		"consumer": dlq.Consumer("inventory", productConsumerName, "DEAD_LETTER", replayProduct),
	}) {
		return
	}
	if projector.Command("inventory", map[string]func(context.Context, projector.Operator) error{"recover": recoverProducts}) {
		return
	}
	service.Main("inventory", service.HTTP(registerRoutes))
}

func replayProduct(ctx context.Context, tx pgx.Tx, raw []byte) (string, error) {
	return projector.ApplyOne(ctx, tx, (&productProjector{}).newBatch(), raw)
}
