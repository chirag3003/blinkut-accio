// Command update-product changes one product in Catalog and publishes its
// new revision. The revision increases only when a replicated field
// changes, and the ProductUpdated record commits with the new revision in
// one Catalog transaction. Run from the repository root with DATABASE_URL
// set.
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
	catalogdb "blinkut/services/catalog/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	productID := flag.String("product", "", "product ID to update")
	name := flag.String("name", "", "product name")
	brand := flag.String("brand", "", "brand, empty clears it")
	image := flag.String("image", "", "image URL, empty clears it")
	description := flag.String("description", "", "description, empty clears it")
	packSize := flag.Float64("pack-size", 0, "pack size, for example 500")
	unit := flag.String("unit", "", "pack unit, for example ml")
	price := flag.Int64("price", -1, "selling price in paise")
	mrp := flag.Int64("mrp", -1, "maximum retail price in paise")
	flash := flag.Bool("flash", false, "flash sale flag")
	active := flag.Bool("active", true, "active flag")
	flag.Parse()
	if *productID == "" {
		log.Fatal("update-product: -product is required")
	}
	ctx := context.Background()
	url, err := config.Secret("DATABASE_URL")
	if err != nil {
		log.Fatalf("update-product: %v", err)
	}
	if url == "" {
		log.Fatal("update-product: DATABASE_URL is required")
	}
	pool, err := postgres.Open(ctx, url, 1)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	next := productState{
		name: *name, brand: postgres.TextOrNull(*brand), image: postgres.TextOrNull(*image), description: postgres.TextOrNull(*description),
		quantity: *packSize, unit: *unit, sellingPrice: *price, mrp: *mrp, flash: *flash, active: *active,
	}
	set := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })
	version, err := updateProduct(ctx, pool, *productID, next, set)
	if err != nil {
		log.Fatalf("update-product: %v", err)
	}
	if version.Bumped {
		fmt.Printf("update-product: product %s revised to price_version %d\n", *productID, version.PriceVersion)
	} else {
		fmt.Printf("update-product: product %s updated, price_version %d unchanged\n", *productID, version.PriceVersion)
	}
}

// productState is everything the command may change. Fields not set on the
// command line keep their current values.
type productState struct {
	name, unit    string
	brand, image  pgtype.Text
	description   pgtype.Text
	quantity      float64
	sellingPrice  int64
	mrp           int64
	flash, active bool
}

type updateResult struct {
	PriceVersion int64
	Bumped       bool
}

// updateProduct commits the product's new state and, when a replicated field
// changed, its next revision and ProductUpdated record together. Invalid
// prices and pack sizes change nothing.
func updateProduct(ctx context.Context, pool *pgxpool.Pool, productID string, next productState, set map[string]bool) (updateResult, error) {
	var res updateResult
	tx, err := pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(ctx)
	q := catalogdb.New(tx)
	row, err := q.LockProduct(ctx, productID)
	if errors.Is(err, pgx.ErrNoRows) {
		return res, fmt.Errorf("no such product %s", productID)
	}
	if err != nil {
		return res, err
	}
	current := stateOf(row)
	merged := current.overlay(next, set)
	if err := merged.validate(); err != nil {
		return res, err
	}
	res.PriceVersion = row.PriceVersion
	if replicatedChanged(current, merged) {
		res.PriceVersion++
		res.Bumped = true
	}
	if err := q.UpdateProduct(ctx, catalogdb.UpdateProductParams{
		ID: productID, Name: merged.name, Description: merged.description,
		Brand: merged.brand, ImageUrl: merged.image, Quantity: merged.quantity, Unit: merged.unit,
		Mrp: merged.mrp, SellingPrice: merged.sellingPrice, PriceVersion: res.PriceVersion,
		IsFlashSale: merged.flash, IsActive: merged.active,
	}); err != nil {
		return res, err
	}
	if res.Bumped {
		if err := insertProductEvent(ctx, q, productID, merged, res.PriceVersion); err != nil {
			return res, err
		}
	}
	return res, tx.Commit(ctx)
}

func stateOf(row catalogdb.LockProductRow) productState {
	return productState{
		name: row.Name, brand: row.Brand, image: row.ImageUrl, description: row.Description,
		quantity: row.Quantity, unit: row.Unit, sellingPrice: row.SellingPrice, mrp: row.Mrp,
		flash: row.IsFlashSale, active: row.IsActive,
	}
}

// overlay applies exactly the fields the operator set.
func (s productState) overlay(next productState, set map[string]bool) productState {
	if set["name"] {
		s.name = next.name
	}
	if set["brand"] {
		s.brand = next.brand
	}
	if set["image"] {
		s.image = next.image
	}
	if set["description"] {
		s.description = next.description
	}
	if set["pack-size"] {
		s.quantity = next.quantity
	}
	if set["unit"] {
		s.unit = next.unit
	}
	if set["price"] {
		s.sellingPrice = next.sellingPrice
	}
	if set["mrp"] {
		s.mrp = next.mrp
	}
	if set["flash"] {
		s.flash = next.flash
	}
	if set["active"] {
		s.active = next.active
	}
	return s
}

// validate rejects invalid prices and pack sizes. The database enforces the
// same rules on the row.
func (s productState) validate() error {
	if s.name == "" {
		return errors.New("invalid name: must not be empty")
	}
	if s.unit == "" {
		return errors.New("invalid unit: must not be empty")
	}
	if s.quantity <= 0 {
		return fmt.Errorf("invalid pack size %v: must be positive", s.quantity)
	}
	if s.mrp < 0 {
		return fmt.Errorf("invalid MRP %d: must not be negative", s.mrp)
	}
	if s.sellingPrice < 0 || s.sellingPrice > s.mrp {
		return fmt.Errorf("invalid selling price %d: must be between 0 and MRP %d", s.sellingPrice, s.mrp)
	}
	return nil
}

// replicatedChanged reports whether any field Inventory replicates changed.
// Only those raise the product revision.
func replicatedChanged(a, b productState) bool {
	return a.name != b.name || a.brand != b.brand || a.image != b.image ||
		a.quantity != b.quantity || a.unit != b.unit || a.sellingPrice != b.sellingPrice ||
		a.active != b.active || a.flash != b.flash
}

func insertProductEvent(ctx context.Context, q *catalogdb.Queries, productID string, s productState, version int64) error {
	env, err := events.NewProductUpdated(productID, version, events.ProductUpdatedData{
		Name: s.name, Brand: textPtr(s.brand), ImageURL: textPtr(s.image),
		Quantity: s.quantity, Unit: s.unit, SellingPrice: s.sellingPrice,
		IsActive: s.active, IsFlashSale: s.flash,
	}, uuid.NewString(), time.Now().UTC())
	if err != nil {
		return err
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return q.InsertOutboxEvent(ctx, catalogdb.InsertOutboxEventParams{
		EventID: postgres.UUID(env.EventID), AggregateType: env.AggregateType,
		AggregateID: env.AggregateID, AggregateVersion: env.AggregateVersion, EventType: env.EventType,
		RoutingKey: events.RoutingProductUpdated, Payload: payload,
	})
}

func textPtr(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	return &t.String
}
