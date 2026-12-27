// Command restock adds units to one product's stock at one store, raising
// its total stock and publishing StockReplenished. It writes through
// Inventory's own data access and outbox, so the service publishes and
// Catalog projects the change normally. Run from the repository root with
// DATABASE_URL set.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/events"
	"blinkut/internal/postgres"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	storeID := flag.String("store", "", "store ID to restock")
	productID := flag.String("product", "", "product ID to restock")
	qty := flag.Int64("qty", 0, "units to add")
	flag.Parse()
	if *storeID == "" || *productID == "" {
		log.Fatal("restock: -store and -product are required")
	}
	if *qty <= 0 {
		log.Fatalf("restock: invalid quantity %d: must be positive", *qty)
	}
	ctx := context.Background()
	url, err := config.Secret("DATABASE_URL")
	if err != nil {
		log.Fatalf("restock: %v", err)
	}
	if url == "" {
		log.Fatal("restock: DATABASE_URL is required")
	}
	pool, err := postgres.Open(ctx, url, 1)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	level, err := restock(ctx, pool, *storeID, *productID, *qty)
	if err != nil {
		log.Fatalf("restock: %v", err)
	}
	fmt.Printf("restock: store %s product %s +%d units: available %d version %d\n",
		*storeID, *productID, *qty, level.Available, level.Version)
}

// restock moves units into one stock row and its StockReplenished record in
// one Inventory transaction. Only an existing row can be restocked.
func restock(ctx context.Context, pool *pgxpool.Pool, storeID, productID string, qty int64) (inventorydb.RestockRow, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return inventorydb.RestockRow{}, err
	}
	defer tx.Rollback(ctx)
	q := inventorydb.New(tx)
	level, err := q.Restock(ctx, inventorydb.RestockParams{Qty: qty, StoreID: storeID, ProductID: productID})
	if errors.Is(err, pgx.ErrNoRows) {
		return level, fmt.Errorf("no stock row for store %s product %s: seed or eval-setup it first", storeID, productID)
	}
	if err != nil {
		return level, err
	}
	if err := insertReplenished(ctx, q, storeID, productID, level); err != nil {
		return level, err
	}
	return level, tx.Commit(ctx)
}

func insertReplenished(ctx context.Context, q *inventorydb.Queries, storeID, productID string, level inventorydb.RestockRow) error {
	env, err := events.NewStockReplenished(storeID, productID, level.Version, level.Available, uuid.NewString(), time.Now().UTC())
	if err != nil {
		return err
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, inventorydb.InsertOutboxEventParams{
		EventID: postgres.UUID(env.EventID), AggregateType: env.AggregateType,
		AggregateID: env.AggregateID, AggregateVersion: env.AggregateVersion, EventType: env.EventType,
		RoutingKey: events.RoutingStockReplenished, Payload: payload,
	})
}
