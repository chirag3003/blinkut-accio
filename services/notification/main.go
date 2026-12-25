package main

import (
	"context"
	"log/slog"
	"sync"

	"blinkut/internal/dlq"
	"blinkut/internal/service"
	notificationdb "blinkut/services/notification/db/generated"

	"github.com/jackc/pgx/v5"
)

func main() {
	if dlq.Run("notification", map[string]dlq.Source{
		"consumer": dlq.Consumer("notification", consumerName, "QUARANTINED", replayInput),
		"delivery": dlq.Job(pgx.Identifier{"notification", "deliveries"}, dlq.ID, "notification_type", "PENDING",
			"superseded_at IS NULL AND delivered_at IS NULL"),
	}) {
		return
	}
	service.Main("notification", run)
}

func replayInput(ctx context.Context, tx pgx.Tx, raw []byte) (string, error) {
	ev, err := parseOrderEvent(raw)
	if err != nil {
		return err.Error(), nil
	}
	_, _, _, err = createDeliveryJob(ctx, notificationdb.New(tx), ev)
	return "", err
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
