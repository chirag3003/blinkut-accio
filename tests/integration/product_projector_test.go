package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/postgres"
	"blinkut/internal/rabbitmq"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// TestInventoryProductProjector covers Inventory's consumer of
// catalog.stream: one leader, its own checkpoint, quarantine, version order
// and evaluation setup while it is paused.
func TestInventoryProductProjector(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	gate := holdProductProjector(t, pool)
	sale := StartSale(t, s, 2)
	gw := sale.Gateways[0].URL

	// A successful evaluation setup allows an immediate Reservation even
	// while the product projector is paused.
	users := EvalSetup(t, gw, "paused-store", "paused-product", 5, 1)
	Reserve(t, gw, users[0].Token, "paused-reserve", reserveBody("paused-store", "paused-product", 1), http.StatusOK, "")
	gate.release(t)

	t.Run("one replica leads and the others stand by", func(t *testing.T) {
		Eventually(t, 15*time.Second, func() bool {
			active := 0
			for _, p := range sale.Inventories {
				if bytes.Contains(p.Logs(t), []byte(`"inventory product projector active"`)) {
					active++
				}
			}
			return active == 1
		})
	})

	t.Run("product changes reach the projection and its checkpoint", func(t *testing.T) {
		EvalSetup(t, gw, "s1", "milk", 5, 1)
		Eventually(t, 15*time.Second, func() bool {
			version, _ := projectedProduct(t, pool, "milk")
			return version == 1 && productCheckpoint(t, pool) >= 0
		})
	})

	t.Run("a malformed delivery is quarantined", func(t *testing.T) {
		raw := []byte{0xff, '{', '\n'}
		publishProducts(t, s, raw)
		Eventually(t, 15*time.Second, func() bool {
			count, got := productDeadLetters(t, pool)
			return count == 1 && bytes.Equal(got, raw)
		})
	})

	t.Run("a delayed older event never moves a revision backwards", func(t *testing.T) {
		publishProducts(t, s, productPayload(t, "milk", 2, "Renamed Milk", 2500))
		holders := EvalSetup(t, gw, "s1", "milk", 5, 2)
		Eventually(t, 15*time.Second, func() bool {
			res, err := TryReserve(t.Context(), gw, holders[0].Token, "", reserveAtBody("s1", "milk", 1, 2))
			return err == nil && res.Status == http.StatusOK
		})
		publishProducts(t, s,
			productPayload(t, "milk", 1, "Stale Milk", 10000),
			productPayload(t, "milk", 3, "Sentinel", 3000))
		Eventually(t, 15*time.Second, func() bool {
			version, name := projectedProduct(t, pool, "milk")
			return version == 3 && name == "Sentinel"
		})
		Reserve(t, gw, holders[1].Token, "stale-reserve", reserveAtBody("s1", "milk", 1, 1), http.StatusConflict, "PRICE_CHANGED")
	})
}

func productPayload(t *testing.T, productID string, version int64, name string, price int64) []byte {
	t.Helper()
	event, err := events.NewProductUpdated(productID, version, events.ProductUpdatedData{
		Name: name, Quantity: 1, Unit: "unit", SellingPrice: price, IsActive: true,
	}, "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	ValidateEvent(t, body)
	return body
}

func publishProducts(t *testing.T, s *Stack, bodies ...[]byte) {
	t.Helper()
	WithBroker(t, s, func(ch *amqp.Channel) error {
		if err := ch.Confirm(false); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for _, body := range bodies {
			confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, rabbitmq.CatalogExchange, "product.updated", true, false,
				amqp.Publishing{Body: body, DeliveryMode: amqp.Persistent})
			if err != nil {
				return err
			}
			if ack, err := confirm.WaitContext(ctx); err != nil {
				return err
			} else if !ack {
				t.Fatal("broker rejected test product event")
			}
		}
		return nil
	})
}

func projectedProduct(t *testing.T, pool *pgxpool.Pool, productID string) (int64, string) {
	t.Helper()
	var version int64
	var name string
	if err := pool.QueryRow(t.Context(),
		`SELECT version, name FROM inventory.product_projection WHERE product_id = $1`, productID,
	).Scan(&version, &name); err != nil {
		t.Fatal(err)
	}
	return version, name
}

func productCheckpoint(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	var offset int64
	if err := pool.QueryRow(t.Context(), `
		SELECT last_processed_offset FROM inventory.consumer_checkpoints
		WHERE consumer_name = 'inventory-products' AND stream_name = 'catalog.stream'`).Scan(&offset); err != nil {
		return -1
	}
	return offset
}

func productDeadLetters(t *testing.T, pool *pgxpool.Pool) (int64, []byte) {
	t.Helper()
	var count int64
	var raw []byte
	if err := pool.QueryRow(t.Context(), `
		SELECT count(*), COALESCE((SELECT raw_payload FROM inventory.dead_letter_events
			WHERE consumer_name = 'inventory-products' LIMIT 1), '\x'::bytea)
		FROM inventory.dead_letter_events WHERE consumer_name = 'inventory-products'`).Scan(&count, &raw); err != nil {
		t.Fatal(err)
	}
	return count, raw
}

// productProjectorGate pauses the projector at its leadership lock. Taken
// before the services start, no replica can consume until it is released.
type productProjectorGate struct{ conn *pgxpool.Conn }

func holdProductProjector(t *testing.T, pool *pgxpool.Pool) *productProjectorGate {
	t.Helper()
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Closing the session also releases the lock, for a test that fails early.
	t.Cleanup(func() {
		conn.Conn().Close(context.Background())
		conn.Release()
	})
	if _, err := conn.Exec(t.Context(), `
		SELECT pg_advisory_lock(hashtextextended('inventory-product-projector:catalog.stream', 0))`); err != nil {
		t.Fatal(err)
	}
	return &productProjectorGate{conn: conn}
}

func (g *productProjectorGate) release(t *testing.T) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `
		SELECT pg_advisory_unlock(hashtextextended('inventory-product-projector:catalog.stream', 0))`); err != nil {
		t.Fatal(err)
	}
}
