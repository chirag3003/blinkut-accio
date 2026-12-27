package config_test

import (
	"os"
	"path/filepath"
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

func writeSecretFile(t *testing.T, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	return path
}

func TestSecretResolution(t *testing.T) {
	t.Run("unset returns empty without error", func(t *testing.T) {
		t.Setenv("TEST_CRED", "")
		t.Setenv("TEST_CRED_FILE", "")
		got, err := config.Secret("TEST_CRED")
		if err != nil || got != "" {
			t.Fatalf("got (%q, %v), want (\"\", nil)", got, err)
		}
	})

	t.Run("direct value works", func(t *testing.T) {
		t.Setenv("TEST_CRED", "direct-secret-value")
		t.Setenv("TEST_CRED_FILE", "")
		got, err := config.Secret("TEST_CRED")
		if err != nil || got != "direct-secret-value" {
			t.Fatalf("got (%q, %v), want direct-secret-value", got, err)
		}
	})

	t.Run("file value strips trailing LF and CRLF", func(t *testing.T) {
		for name, raw := range map[string]string{
			"no-newline": "file-secret-1",
			"lf":         "file-secret-1\n",
			"crlf":       "file-secret-1\r\n",
			"multi-lf":   "file-secret-1\n\n",
		} {
			t.Run(name, func(t *testing.T) {
				t.Setenv("TEST_CRED", "")
				t.Setenv("TEST_CRED_FILE", writeSecretFile(t, name, raw, 0o400))
				got, err := config.Secret("TEST_CRED")
				if err != nil || got != "file-secret-1" {
					t.Fatalf("got (%q, %v), want file-secret-1", got, err)
				}
			})
		}
	})

	t.Run("conflicting env and file fails without leaking value", func(t *testing.T) {
		const directVal = "super-secret-direct-value"
		const fileVal = "super-secret-file-value"
		t.Setenv("TEST_CRED", directVal)
		t.Setenv("TEST_CRED_FILE", writeSecretFile(t, "cred", fileVal+"\n", 0o400))
		_, err := config.Secret("TEST_CRED")
		if err == nil {
			t.Fatal("expected error when both direct and _FILE are set")
		}
		msg := err.Error()
		if !strings.Contains(msg, "TEST_CRED") || !strings.Contains(msg, "TEST_CRED_FILE") {
			t.Fatalf("error should name setting and _FILE: %s", msg)
		}
		if strings.Contains(msg, directVal) || strings.Contains(msg, fileVal) {
			t.Fatalf("error leaked secret: %s", msg)
		}
	})

	t.Run("missing file fails naming setting", func(t *testing.T) {
		const fakeSecret = "postgres://u:supersecret@db/app"
		t.Setenv("TEST_CRED", "")
		t.Setenv("TEST_CRED_FILE", filepath.Join(t.TempDir(), fakeSecret))
		_, err := config.Secret("TEST_CRED")
		if err == nil {
			t.Fatal("expected error for missing file")
		}
		msg := err.Error()
		if !strings.Contains(msg, "TEST_CRED_FILE") {
			t.Fatalf("error should name TEST_CRED_FILE: %s", msg)
		}
		if strings.Contains(msg, fakeSecret) {
			t.Fatalf("error leaked path/value: %s", msg)
		}
	})

	t.Run("empty or newline-only file fails naming setting", func(t *testing.T) {
		for name, raw := range map[string]string{
			"empty":   "",
			"lf-only": "\n",
			"crlf":    "\r\n",
			"spaces":  "   \n",
		} {
			t.Run(name, func(t *testing.T) {
				t.Setenv("TEST_CRED", "")
				t.Setenv("TEST_CRED_FILE", writeSecretFile(t, name, raw, 0o400))
				_, err := config.Secret("TEST_CRED")
				if err == nil || !strings.Contains(err.Error(), "TEST_CRED_FILE") {
					t.Fatalf("expected TEST_CRED_FILE error, got %v", err)
				}
			})
		}
	})

	t.Run("unreadable file fails naming setting", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses file permissions")
		}
		const content = "unreadable-secret-payload"
		t.Setenv("TEST_CRED", "")
		t.Setenv("TEST_CRED_FILE", writeSecretFile(t, "unreadable", content, 0o000))
		_, err := config.Secret("TEST_CRED")
		if err == nil {
			t.Fatal("expected error for unreadable file")
		}
		msg := err.Error()
		if !strings.Contains(msg, "TEST_CRED_FILE") {
			t.Fatalf("error should name TEST_CRED_FILE: %s", msg)
		}
		if strings.Contains(msg, content) {
			t.Fatalf("error leaked secret: %s", msg)
		}
	})
}

func TestLoadFromSecretFiles(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("REDIS_URL", "")
	t.Setenv("RABBITMQ_URL", "")
	t.Setenv("DATABASE_URL_FILE", writeSecretFile(t, "db", "postgres://user:pass@localhost/db\n", 0o444))
	t.Setenv("REDIS_URL_FILE", writeSecretFile(t, "redis", "redis://localhost:6379\r\n", 0o444))
	t.Setenv("RABBITMQ_URL_FILE", writeSecretFile(t, "rmq", "amqp://user:pass@localhost/\n", 0o444))
	for _, caller := range []string{"GATEWAY", "INVENTORY", "CHECKOUT", "CATALOG"} {
		t.Setenv("INTERNAL_SECRET_"+caller, "")
		t.Setenv("INTERNAL_SECRET_"+caller+"_FILE", writeSecretFile(t, "int-"+caller, "file-secret-"+caller+"\n", 0o444))
	}

	c, err := config.Load("inventory")
	if err != nil {
		t.Fatalf("Load(inventory) from files: %v", err)
	}
	if c.DatabaseURL != "postgres://user:pass@localhost/db" ||
		c.RedisURL != "redis://localhost:6379" ||
		c.RabbitMQURL != "amqp://user:pass@localhost/" {
		t.Fatalf("unexpected URLs: db=%q redis=%q rmq=%q", c.DatabaseURL, c.RedisURL, c.RabbitMQURL)
	}
	for _, caller := range []string{"gateway", "inventory", "checkout", "catalog"} {
		want := "file-secret-" + strings.ToUpper(caller)
		if c.InternalSecrets[caller] != want {
			t.Fatalf("InternalSecrets[%s] = %q, want %q", caller, c.InternalSecrets[caller], want)
		}
	}
}

func TestLoadRejectsConflictingJWTSigningKey(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
	t.Setenv("JWT_SIGNING_KEY_FILE", writeSecretFile(t, "key.pem", "dummy-pem\n", 0o444))
	t.Setenv("JWT_SIGNING_KEY_PEM", "dummy-inline-pem")
	_, err := config.Load("gateway")
	if err == nil {
		t.Fatal("expected error when both JWT_SIGNING_KEY_FILE and JWT_SIGNING_KEY_PEM are set")
	}
	msg := err.Error()
	if !strings.Contains(msg, "JWT_SIGNING_KEY_FILE") || !strings.Contains(msg, "JWT_SIGNING_KEY_PEM") {
		t.Fatalf("error should name both settings: %s", msg)
	}
	if strings.Contains(msg, "dummy-inline-pem") {
		t.Fatalf("error leaked key: %s", msg)
	}
}
