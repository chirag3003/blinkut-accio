package main

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
	"blinkut/internal/middleware"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

// docs/openapi.yaml lists exactly the routes that the Gateway serves.
func TestEveryPublicRouteIsDocumented(t *testing.T) {
	t.Setenv("OTP_HMAC_SECRET", strings.Repeat("s", 32))
	key, err := auth.GenerateRSAKey()
	if err != nil {
		t.Fatal(err)
	}
	// Registering routes needs no answer from a dependency.
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/none?connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer rdb.Close()
	app := fiber.New()
	app.Get("/healthz", middleware.Health) // As internal/service does.
	resources := &service.Resources{
		Pools: map[string]*pgxpool.Pool{"auth": pool}, Redis: rdb,
		Config: config.Config{
			CatalogURL: "http://127.0.0.1:1", InventoryURL: "http://127.0.0.1:1", CheckoutURL: "http://127.0.0.1:1",
			ProxyTimeout: time.Second, ReadTimeout: time.Second, ProxyMaxConns: 1,
			EvalEnabled: true, EvalCleanupInterval: time.Hour, InternalSecrets: map[string]string{"gateway": "s"},
			JWTSigningKeyID: "k", JWTAccessTTL: time.Minute, JWTSigningKeyPEM: string(pem.EncodeToMemory(
				&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
		},
	}
	defer resources.Stop()
	if err := registerRoutes(app, resources); err != nil {
		t.Fatal(err)
	}

	var served []string
	for _, route := range app.GetRoutes(true) {
		if route.Method != fiber.MethodHead { // Fiber adds HEAD to every GET.
			served = append(served, route.Method+" "+regexp.MustCompile(`:(\w+)`).ReplaceAllString(route.Path, "{$1}"))
		}
	}
	raw, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var documented []string
	for path, item := range doc.Paths {
		for method := range item {
			if method != "parameters" {
				documented = append(documented, strings.ToUpper(method)+" "+path)
			}
		}
	}
	slices.Sort(served)
	slices.Sort(documented)
	if !slices.Equal(served, documented) {
		t.Fatalf("the Gateway serves\n%s\nOpenAPI documents\n%s", strings.Join(served, "\n"), strings.Join(documented, "\n"))
	}
}
