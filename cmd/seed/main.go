// Command seed loads the whole sale of the evaluation brief in one run:
// stores, localities, categories, products and their opening stock, in
// batches. It writes through each owning service's own data access and
// outbox, so the services publish and project the changes normally. A rerun
// creates only what is missing: it adds no stock and moves no version
// backwards. Run from the repository root with DATABASE_URL set.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/events"
	"blinkut/internal/geodiscovery"
	"blinkut/internal/postgres"
	catalogdb "blinkut/services/catalog/db/generated"
	inventorydb "blinkut/services/inventory/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type plan struct {
	storeCount, productCount int
	units                    int64
	radiusM, batchSize       int
}

func (p plan) validate(maxDeliveryRadiusM int) error {
	if p.storeCount <= 0 {
		return errors.New("stores must be positive")
	}
	if p.productCount <= 0 || p.productCount > len(seedProducts) {
		return fmt.Errorf("products must be between 1 and %d", len(seedProducts))
	}
	if p.units <= 0 {
		return errors.New("units must be positive")
	}
	rows := int64(p.storeCount * p.productCount)
	if p.units%rows != 0 {
		return fmt.Errorf("units must divide evenly across %d store-product rows", rows)
	}
	if p.radiusM < 0 || p.radiusM > maxDeliveryRadiusM {
		return fmt.Errorf("invalid store radius %d: must be between 0 and %d", p.radiusM, maxDeliveryRadiusM)
	}
	if p.batchSize <= 0 {
		return errors.New("batch size must be positive")
	}
	return nil
}

type counts struct{ stores, localities, categories, products, stockRows, batches int }

func main() {
	storeCount := flag.Int("stores", 500, "dark stores to create")
	productCount := flag.Int("products", 20, "products to create, at most 20")
	units := flag.Int64("units", 50000, "total units of opening stock")
	radius := flag.Int("radius", 3000, "store delivery radius in meters")
	flag.Parse()
	batchSize, err := config.PositiveInt("SEED_BATCH_SIZE", 500)
	if err != nil {
		log.Fatalf("seed: %v", err)
	}
	p := plan{storeCount: *storeCount, productCount: *productCount, units: *units, radiusM: *radius, batchSize: batchSize}
	maxDeliveryRadiusM, err := geodiscovery.MaxRadiusM()
	if err != nil {
		log.Fatalf("seed: %v", err)
	}
	if err := p.validate(maxDeliveryRadiusM); err != nil {
		log.Fatalf("seed: %v", err)
	}
	ctx := context.Background()
	pool, err := postgres.Open(ctx, databaseURL(), 2)
	if err != nil {
		log.Fatalf("seed: %v", err)
	}
	defer pool.Close()
	done, err := run(ctx, pool, p)
	if err != nil {
		log.Fatalf("seed: %v", err)
	}
	flashes := 0
	for i := range p.productCount {
		if seedProducts[i].flash {
			flashes++
		}
	}
	fmt.Printf("seed: stores %d (%d new), localities %d (%d new), categories %d (%d new), "+
		"products %d (%d new, %d flash), stock rows %d (%d new), units %d, batches %d\n",
		p.storeCount, done.stores, len(seedLocalities), done.localities, len(seedCategories), done.categories,
		p.productCount, done.products, flashes, p.storeCount*p.productCount, done.stockRows, p.units, done.batches)
}

func databaseURL() string {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		log.Fatal("seed: DATABASE_URL is required")
	}
	return url
}

// run seeds Catalog first, then Inventory's stock in batches. Each part
// commits its changes and its outbox records together, on the owning
// service's own tables.
func run(ctx context.Context, pool *pgxpool.Pool, p plan) (counts, error) {
	var done counts
	corrID := uuid.NewString()
	now := time.Now().UTC()
	catalog, err := seedCatalog(ctx, pool, p, corrID, now)
	if err != nil {
		return done, err
	}
	done.stores, done.localities, done.categories, done.products =
		catalog.stores, catalog.localities, catalog.categories, catalog.products
	stock, batches, err := seedStock(ctx, pool, p, corrID, now)
	if err != nil {
		return done, err
	}
	done.stockRows, done.batches = stock, batches
	return done, nil
}

type catalogCounts struct{ stores, localities, categories, products int }

func seedCatalog(ctx context.Context, pool *pgxpool.Pool, p plan, corrID string, now time.Time) (catalogCounts, error) {
	var done catalogCounts
	tx, err := pool.Begin(ctx)
	if err != nil {
		return done, err
	}
	defer tx.Rollback(ctx)
	q := catalogdb.New(tx)

	for i := range seedLocalities {
		rows, err := q.InsertSeedLocality(ctx, catalogdb.InsertSeedLocalityParams{
			ID: localityID(i), Name: seedLocalities[i].name, City: cityName,
			Latitude: seedLocalities[i].latitude, Longitude: seedLocalities[i].longitude,
		})
		if err != nil {
			return done, fmt.Errorf("insert localities: %w", err)
		}
		done.localities += int(rows)
	}
	for i := range seedCategories {
		rows, err := q.InsertSeedCategory(ctx, catalogdb.InsertSeedCategoryParams{
			ID: pgtype.UUID{Bytes: categoryID(i), Valid: true}, Name: seedCategories[i].name, ImageUrl: pgText(seedCategories[i].imageURL),
		})
		if err != nil {
			return done, fmt.Errorf("insert categories: %w", err)
		}
		done.categories += int(rows)
	}
	for i := range p.storeCount {
		lat, lng := storeSpread(i)
		rows, err := q.InsertSeedStore(ctx, catalogdb.InsertSeedStoreParams{
			ID: storeID(i), Name: storeName(i), Latitude: lat, Longitude: lng, ServiceRadiusM: int32(p.radiusM),
		})
		if err != nil {
			return done, fmt.Errorf("insert stores: %w", err)
		}
		done.stores += int(rows)
	}
	for i := range p.productCount {
		prod := seedProducts[i]
		rows, err := q.InsertSeedProduct(ctx, catalogdb.InsertSeedProductParams{
			ID: seedProductID(i), CategoryID: pgtype.UUID{Bytes: categoryID(prod.category), Valid: true},
			Name: prod.name, Description: pgText(prod.name + " for the festival sale"), Brand: pgText(prod.brand),
			Quantity: prod.quantity, Unit: prod.unit, Mrp: prod.mrp, SellingPrice: prod.sellingPrice,
			ImageUrl: pgText(fmt.Sprintf("/images/%s.webp", seedProductID(i))), IsFlashSale: prod.flash,
		})
		if err != nil {
			return done, fmt.Errorf("insert products: %w", err)
		}
		if rows == 0 {
			continue // Already seeded: its revision stays where it is.
		}
		done.products++
		if err := insertProductEvent(ctx, q, seedProductID(i), prod, 1, corrID, now); err != nil {
			return done, err
		}
	}
	if err := q.AdvanceStoreIndexRevision(ctx); err != nil {
		return done, err
	}
	return done, tx.Commit(ctx)
}

func insertProductEvent(ctx context.Context, q *catalogdb.Queries, id string, prod seedProduct, version int64, corrID string, now time.Time) error {
	env, err := events.NewProductUpdated(id, version, events.ProductUpdatedData{
		Name: prod.name, Brand: pgTextPtr(prod.brand), ImageURL: pgTextPtr(fmt.Sprintf("/images/%s.webp", id)),
		Quantity: prod.quantity, Unit: prod.unit, SellingPrice: prod.sellingPrice,
		IsActive: true, IsFlashSale: prod.flash,
	}, corrID, now)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, catalogdb.InsertOutboxEventParams{
		EventID: pgtype.UUID{Bytes: env.EventID, Valid: true}, AggregateType: env.AggregateType,
		AggregateID: env.AggregateID, AggregateVersion: env.AggregateVersion, EventType: env.EventType,
		RoutingKey: events.RoutingProductUpdated, Payload: payload,
	})
}

// stockPair is one store-product stock row the sale opens.
type stockPair struct{ storeID, productID string }

// seedStock writes the opening stock in batches. Each batch skips rows that
// already exist and writes their StockInitialized records in the same
// transaction, so a rerun adds no stock and no version.
func seedStock(ctx context.Context, pool *pgxpool.Pool, p plan, corrID string, now time.Time) (int, int, error) {
	perRow := p.units / int64(p.storeCount*p.productCount)
	rows := make([]stockPair, 0, p.storeCount*p.productCount)
	for s := range p.storeCount {
		for pr := range p.productCount {
			rows = append(rows, stockPair{storeID(s), seedProductID(pr)})
		}
	}
	inserted, batches := 0, 0
	for start := 0; start < len(rows); start += p.batchSize {
		batch := rows[start:min(start+p.batchSize, len(rows))]
		n, err := seedStockBatch(ctx, pool, batch, perRow, corrID, now)
		if err != nil {
			return inserted, batches, err
		}
		inserted += n
		batches++
	}
	return inserted, batches, nil
}

func seedStockBatch(ctx context.Context, pool *pgxpool.Pool, batch []stockPair, perRow int64, corrID string, now time.Time) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	q := inventorydb.New(tx)

	seen := make(map[string]bool, len(batch))
	storeIDs := make([]string, 0, len(batch))
	for _, row := range batch {
		if !seen[row.storeID] {
			seen[row.storeID] = true
			storeIDs = append(storeIDs, row.storeID)
		}
	}
	existing, err := q.ExistingStocks(ctx, storeIDs)
	if err != nil {
		return 0, fmt.Errorf("read existing stock: %w", err)
	}
	have := make(map[[2]string]bool, len(existing))
	for _, row := range existing {
		have[[2]string{row.StoreID, row.ProductID}] = true
	}

	var stock []inventorydb.InsertSeedStocksParams
	var outbox []inventorydb.InsertOutboxEventsParams
	for _, row := range batch {
		if have[[2]string{row.storeID, row.productID}] {
			continue
		}
		stock = append(stock, inventorydb.InsertSeedStocksParams{
			StoreID: row.storeID, ProductID: row.productID, TotalStocked: perRow,
			Available: perRow, Reserved: 0, Sold: 0, Version: 1,
		})
		env, err := events.NewStockInitialized(row.storeID, row.productID, 1, perRow, corrID, now)
		if err != nil {
			return 0, err
		}
		payload, err := json.Marshal(env)
		if err != nil {
			return 0, err
		}
		outbox = append(outbox, inventorydb.InsertOutboxEventsParams{
			EventID: pgtype.UUID{Bytes: env.EventID, Valid: true}, AggregateType: env.AggregateType,
			AggregateID: env.AggregateID, AggregateVersion: env.AggregateVersion, EventType: env.EventType,
			RoutingKey: events.RoutingStockInitialized, Payload: payload,
		})
	}
	if len(stock) > 0 {
		if _, err := q.InsertSeedStocks(ctx, stock); err != nil {
			return 0, fmt.Errorf("insert stock: %w", err)
		}
		if _, err := q.InsertOutboxEvents(ctx, outbox); err != nil {
			return 0, fmt.Errorf("insert stock events: %w", err)
		}
	}
	return len(stock), tx.Commit(ctx)
}

func pgText(s string) pgtype.Text {
	return pgtype.Text{String: s, Valid: s != ""}
}

func pgTextPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
