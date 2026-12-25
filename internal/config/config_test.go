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

func TestGatewayAuthConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
	t.Setenv("EVAL_ENABLED", "true")
	t.Setenv("INTERNAL_SECRET_GATEWAY", "s1")
	t.Setenv("JWT_EXTRA_PUBLIC_KEYS", "k1=/tmp/a.pem,k2=/tmp/b.pem")
	t.Setenv("JWT_ACCESS_TTL", "10m")

	c, err := config.Load("gateway")
	if err != nil {
		t.Fatal(err)
	}
	if !c.EvalEnabled || c.InternalSecrets["gateway"] != "s1" || c.JWTAccessTTL != 10*time.Minute {
		t.Fatalf("unexpected gateway config: %+v", c)
	}
	if c.JWTExtraPublicKeyFiles["k1"] != "/tmp/a.pem" || c.JWTExtraPublicKeyFiles["k2"] != "/tmp/b.pem" {
		t.Fatalf("unexpected extra keys: %+v", c.JWTExtraPublicKeyFiles)
	}
	t.Setenv("EVAL_ENABLED", "yes")
	if _, err := config.Load("gateway"); err == nil {
		t.Fatal("expected error for invalid EVAL_ENABLED")
	}
}
