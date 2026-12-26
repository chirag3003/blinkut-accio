package main

import (
	"context"

	"blinkut/internal/dlq"
	"blinkut/internal/projector"
	"blinkut/internal/service"
)

func main() {
	if dlq.Run("catalog", map[string]dlq.Source{
		"outbox":   dlq.Outbox("catalog"),
		"consumer": dlq.Consumer("catalog", stockConsumerName, "DEAD_LETTER", replayStock),
	}) {
		return
	}
	if projector.Command("catalog", map[string]func(context.Context, projector.Operator) error{
		"rebuild": rebuildStock, "recover": recoverStock,
	}) {
		return
	}
	service.Main("catalog", service.HTTP(registerRoutes))
}
