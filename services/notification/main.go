package main

import (
	"context"
	"log/slog"
	"sync"

	"blinkut/internal/service"
)

func main() {
	service.Main("notification", run)
}

func run(ctx context.Context, r *service.Resources) error {
	cfg, err := loadSettings()
	if err != nil {
		return err
	}
	metrics, err := newMetrics()
	if err != nil {
		return err
	}
	ingestor := newIngestor(r.Pools["ingestion"], r.RabbitMQ, cfg, metrics)
	provider := newMockProvider(r.Pools["delivery"], cfg)
	worker := newDeliveryWorker(r.Pools["delivery"], provider, cfg, metrics)

	var workers sync.WaitGroup
	workers.Go(func() { ingestor.run(ctx) })
	workers.Go(func() { worker.run(ctx) })

	slog.Info("ready")
	<-ctx.Done()
	workers.Wait()
	return nil
}
