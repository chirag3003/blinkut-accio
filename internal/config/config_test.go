package config_test

import (
	"strings"
	"testing"
	"time"

	"blinkut/internal/config"
)

func TestMissingDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	if _, err := config.Load("gateway"); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("expected missing DATABASE_URL, got %v", err)
	}
}

func TestInventoryBudgets(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
	t.Setenv("RABBITMQ_URL", "amqp://localhost")
	t.Setenv("SHUTDOWN_TIMEOUT", "250ms")
	t.Setenv("PG_CUSTOMER_MAX", "")
	t.Setenv("PG_CRITICAL_MAX", "")
	t.Setenv("PG_BACKGROUND_MAX", "")
	c, err := config.Load("inventory")
	if err != nil {
		t.Fatal(err)
	}
	if c.Pools["customer"] != 35 || c.Pools["critical"] != 10 || c.Pools["background"] != 5 {
		t.Fatalf("wrong pool budgets: %v", c.Pools)
	}
	if c.ShutdownTimeout != 250*time.Millisecond {
		t.Fatalf("shutdown timeout: %s", c.ShutdownTimeout)
	}
	t.Setenv("PG_CRITICAL_MAX", "0")
	if _, err := config.Load("inventory"); err == nil || !strings.Contains(err.Error(), "PG_CRITICAL_MAX") {
		t.Fatalf("expected invalid pool budget, got %v", err)
	}
}
