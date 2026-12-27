// Command audit prints what the databases say about the products of a load
// test, as one JSON object. It only reads. Each service's schema is a section
// of its own, taken in one consistent snapshot. Run it on the deployment host
// with DATABASE_URL set, after the writers have stopped:
//
//	audit -pair store-001/product-01 -pair store-002/product-01
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
)

const timeout = time.Minute

// pair is one product at one store.
type pair struct{ storeID, productID string }

// report has one section for each schema.
type report struct {
	Inventory inventoryAudit `json:"inventory"`
	Checkout  checkoutAudit  `json:"checkout"`
}

func main() {
	log.SetFlags(0)
	log.SetPrefix("audit: ")
	pairs, err := parseArgs(os.Args[1:])
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := run(ctx, pairs)
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		log.Fatal(err)
	}
}

func parseArgs(args []string) ([]pair, error) {
	var pairs []pair
	flags := flag.NewFlagSet("audit", flag.ExitOnError)
	flags.Func("pair", "`store/product` to read; repeat it for more", func(value string) error {
		store, product, _ := strings.Cut(value, "/")
		if store == "" || product == "" {
			return errors.New("want store/product")
		}
		pairs = append(pairs, pair{store, product})
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if len(pairs) == 0 {
		return nil, errors.New("at least one -pair is required")
	}
	return pairs, nil
}

func run(ctx context.Context, pairs []pair) (out report, err error) {
	url, err := config.Secret("DATABASE_URL")
	if err != nil {
		return out, err
	}
	if url == "" {
		return out, errors.New("DATABASE_URL is required")
	}
	pool, err := postgres.Open(ctx, url, 1)
	if err != nil {
		return out, err
	}
	defer pool.Close()
	if out.Inventory, err = auditInventory(ctx, pool, pairs); err != nil {
		return out, fmt.Errorf("read inventory: %w", err)
	}
	if out.Checkout, err = auditCheckout(ctx, pool, out.Inventory); err != nil {
		return out, fmt.Errorf("read checkout: %w", err)
	}
	return out, nil
}
