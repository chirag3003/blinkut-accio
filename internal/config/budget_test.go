package config_test

import (
	"os"
	"regexp"
	"strconv"
	"testing"

	"blinkut/internal/config"
)

// Flow 07 §7.6.1: every pool of two replicas, the connections their relays and
// projectors hold outside the pools, and room for operators fit PostgreSQL.
func TestPoolsFitPostgreSQL(t *testing.T) {
	const replicas, headroom = 2, 30
	// One dedicated connection per leader election a replica takes part in: the
	// outbox relay, and the stream consumer if it has one.
	dedicated := map[string]int{"gateway": 0, "inventory": 2, "checkout": 2, "catalog": 2, "notification": 0}
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("REDIS_URL", "redis://localhost")
	t.Setenv("RABBITMQ_URL", "amqp://localhost")
	setInternalSecrets(t)

	total := headroom
	for service, leaders := range dedicated {
		for _, pool := range []string{"AUTH", "CUSTOMER", "CRITICAL", "PAYMENTS", "BACKGROUND", "INGESTION", "DELIVERY"} {
			t.Setenv("PG_"+pool+"_MAX", "")
		}
		c, err := config.Load(service)
		if err != nil {
			t.Fatal(err)
		}
		for _, size := range c.Pools {
			total += replicas * int(size)
		}
		total += replicas * leaders
	}

	compose, err := os.ReadFile("../../compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`PG_MAX_CONNECTIONS:-(\d+)`).FindSubmatch(compose)
	if match == nil {
		t.Fatal("compose.yaml sets no max_connections")
	}
	if limit, _ := strconv.Atoi(string(match[1])); total > limit {
		t.Fatalf("%d connections needed, PostgreSQL allows %d", total, limit)
	}
}
