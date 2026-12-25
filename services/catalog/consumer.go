package main

import (
	"context"
	"errors"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/rabbitmq"
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
)

func (p *stockProjector) consume(ctx context.Context, broker *amqp.Connection, db *pgx.Conn, stepDown context.CancelCauseFunc) error {
	queryCtx, cancel := context.WithTimeout(ctx, p.dbTimeout)
	checkpoint, err := loadStockCheckpoint(queryCtx, catalogdb.New(db))
	cancel()
	if err != nil {
		stepDown(err)
		return err
	}
	var offset any = "first"
	if checkpoint >= 0 {
		offset = checkpoint + 1
	}
	ch, err := broker.Channel()
	if err != nil {
		return err
	}
	if err := ch.Qos(p.prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(rabbitmq.InventoryStream, stockConsumerName, false, false, false, false,
		amqp.Table{"x-stream-offset": offset})
	if err != nil {
		return err
	}
	ping := time.NewTicker(p.pingEach)
	defer ping.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case <-ping.C:
			queryCtx, cancel := context.WithTimeout(ctx, p.dbTimeout)
			err := db.Ping(queryCtx)
			cancel()
			if err != nil {
				stepDown(err)
				return err
			}
		case first, ok := <-deliveries:
			if !ok {
				return errors.New("inventory stream subscription closed")
			}
			batch := p.collect(ctx, first, deliveries)
			next, err := p.flush(ctx, db, checkpoint, batch)
			if err != nil {
				if db.IsClosed() {
					stepDown(err)
				}
				return err
			}
			checkpoint = next
		}
	}
	return nil
}

func (p *stockProjector) collect(ctx context.Context, first amqp.Delivery, deliveries <-chan amqp.Delivery) []amqp.Delivery {
	batch := make([]amqp.Delivery, 0, p.batchSize)
	batch = append(batch, first)
	timer := time.NewTimer(p.flushAfter)
	defer timer.Stop()
	for len(batch) < p.batchSize && ctx.Err() == nil {
		select {
		case <-timer.C:
			return batch
		default:
		}
		select {
		case <-ctx.Done():
			return batch
		case <-timer.C:
			return batch
		case d, ok := <-deliveries:
			if !ok {
				return batch
			}
			batch = append(batch, d)
		}
	}
	return batch
}

func (p *stockProjector) flush(ctx context.Context, db *pgx.Conn, checkpoint int64, deliveries []amqp.Delivery) (int64, error) {
	b := stockBatch{offset: checkpoint, latest: make(map[events.StockKey]stockSnapshot)}
	for _, d := range deliveries {
		offset, ok := d.Headers["x-stream-offset"].(int64)
		if !ok || offset < 0 {
			return checkpoint, errors.New("missing or invalid inventory stream offset")
		}
		if offset <= checkpoint {
			continue // The broker can resume from an earlier chunk.
		}
		if offset <= b.offset {
			return checkpoint, errors.New("inventory stream offsets are out of order")
		}
		b.add(offset, d.Body)
	}
	p.batchSizes.Record(ctx, int64(len(deliveries)))
	if b.offset > checkpoint {
		if err := p.persist(ctx, db, b); err != nil {
			return checkpoint, err
		}
	}
	// The channel belongs to this subscription, so a cumulative ACK covers
	// exactly the deliveries already committed on it.
	return b.offset, deliveries[len(deliveries)-1].Ack(true)
}
