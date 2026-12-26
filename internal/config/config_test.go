package config_test

import (
	"slices"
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
	setInternalSecrets(t)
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

// Only the Gateway is public, so the others must be told to listen beyond the
// host (Flow 01 §1.6).
func TestInternalServicesListenOnLoopback(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
	t.Setenv("RABBITMQ_URL", "amqp://localhost")
	setInternalSecrets(t)
	for service, want := range map[string]string{
		"gateway": ":8080", "inventory": "127.0.0.1:8081", "checkout": "127.0.0.1:8082", "catalog": "127.0.0.1:8083",
	} {
		t.Setenv("HTTP_ADDR", "")
		if c, err := config.Load(service); err != nil || c.HTTPAddr != want {
			t.Errorf("%s listens on %q (%v), want %q", service, c.HTTPAddr, err, want)
		}
		t.Setenv("HTTP_ADDR", ":9000")
		if c, err := config.Load(service); err != nil || c.HTTPAddr != ":9000" {
			t.Errorf("%s ignores HTTP_ADDR: %q (%v)", service, c.HTTPAddr, err)
		}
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

func setInternalSecrets(t *testing.T) {
	t.Helper()
	for _, caller := range []string{"GATEWAY", "INVENTORY", "CHECKOUT", "CATALOG"} {
		t.Setenv("INTERNAL_SECRET_"+caller, "secret-"+caller)
	}
}

// A service that could not make or accept its internal calls must not start.
func TestMissingInternalSecret(t *testing.T) {
	for service, needed := range map[string][]string{
		"gateway":      {"GATEWAY"}, // For evaluation setup.
		"inventory":    {"GATEWAY", "INVENTORY", "CHECKOUT", "CATALOG"},
		"checkout":     {"CHECKOUT"},
		"catalog":      {"GATEWAY", "INVENTORY"},
		"notification": nil,
	} {
		for _, caller := range []string{"GATEWAY", "INVENTORY", "CHECKOUT", "CATALOG"} {
			t.Run(service+" without "+caller, func(t *testing.T) {
				t.Setenv("DATABASE_URL", "postgres://localhost/db")
				t.Setenv("REDIS_URL", "redis://localhost")
				t.Setenv("RABBITMQ_URL", "amqp://localhost")
				t.Setenv("EVAL_ENABLED", "true")
				setInternalSecrets(t)
				key := "INTERNAL_SECRET_" + caller
				t.Setenv(key, "")
				_, err := config.Load(service)
				if !slices.Contains(needed, caller) {
					if err != nil {
						t.Fatalf("%s is not needed: %v", key, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), key+" is required") {
					t.Fatalf("expected missing %s, got %v", key, err)
				}
			})
		}
	}
	t.Run("gateway without evaluation setup", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "postgres://localhost/db")
		t.Setenv("REDIS_URL", "redis://localhost")
		t.Setenv("EVAL_ENABLED", "false")
		t.Setenv("INTERNAL_SECRET_GATEWAY", "")
		if _, err := config.Load("gateway"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestServiceIgnoresSettingsItDoesNotUse(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("RABBITMQ_URL", "amqp://localhost")
	t.Setenv("PROXY_TIMEOUT", "soon")
	t.Setenv("JWT_ACCESS_TTL", "soon")
	if _, err := config.Load("notification"); err != nil {
		t.Fatal(err)
	}
}
