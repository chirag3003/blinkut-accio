package main

import (
	"context"
	"log/slog"

	"blinkut/internal/service"
)

func main() {
	service.Main("notification", run)
}

func run(ctx context.Context, r *service.Resources) error {
	slog.Info("ready")
	<-ctx.Done()
	return nil
}
