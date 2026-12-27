// Run from the repository root. Each owner has an independent Goose history.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"

	"blinkut/internal/config"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func main() {
	url, err := config.Secret("DATABASE_URL")
	if err != nil {
		log.Fatal(err)
	}
	if url == "" {
		log.Fatal("DATABASE_URL is required")
	}
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		log.Fatal("invalid DATABASE_URL")
	}
	db := stdlib.OpenDB(*cfg)
	defer db.Close()
	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		log.Fatal("cannot connect using DATABASE_URL")
	}
	for _, schema := range []string{"auth", "inventory", "checkout", "catalog", "notification"} {
		if err := migrate(ctx, db, schema); err != nil {
			log.Fatalf("%s: %v", schema, err)
		}
	}
}

func migrate(ctx context.Context, db *sql.DB, schema string) error {
	owner := schema
	if schema == "auth" {
		owner = "gateway"
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db,
		os.DirFS("services/"+owner+"/db/migrations"), goose.WithTableName(schema+"_versions"))
	if err != nil {
		return err
	}
	results, err := p.Up(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%s: %d applied\n", schema, len(results))
	return nil
}
