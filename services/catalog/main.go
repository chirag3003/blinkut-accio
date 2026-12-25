package main

import (
	"context"

	"blinkut/internal/service"
)

func main() {
	service.Main("catalog", runCatalog)
}

func runCatalog(ctx context.Context, r *service.Resources) error {
	projector, err := newStockProjector(r.Config, r.RabbitMQ)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		projector.run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	return service.HTTP(registerRoutes)(ctx, r)
}
