package integration

import (
	"net/http"
	"testing"
	"time"

	"blinkut/internal/postgres"
	"blinkut/internal/redis"
)

// Redis comes back with an older snapshot: it says that the revocations are
// complete, but lacks the latest. Nobody noticed the short outage.
func TestStaleRedisSnapshotRevivesNoSession(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	gateway := sale.Gateways[0]
	gateway.Restart(t, "REVOCATION_SYNC_INTERVAL=1h")
	users := EvalSetup(t, gateway.URL, "s1", "milk", 100, 2)
	revoked, active := users[0], users[1]

	rdb, err := redis.Open(t.Context(), s.RedisURL, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := rdb.Save(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	rdb.Close()
	if r := doLogout(t, gateway.URL+"/api/auth/logout", revoked.Token, "", nil); r.StatusCode != http.StatusNoContent {
		t.Fatalf("logout: want 204, got %d", r.StatusCode)
	}
	s.KillDependency(t, "redis")
	s.RestartDependency(t, "redis")

	var last int
	Eventually(t, 10*time.Second, func() bool {
		last = callProtectedReserve(t, gateway.URL, revoked.Token, "s1", "milk", 1)
		if last != http.StatusServiceUnavailable && last != http.StatusUnauthorized {
			t.Fatalf("a logged-out session got %d", last)
		}
		return last == http.StatusUnauthorized
	})
	Reserve(t, gateway.URL, active.Token, "", reserveBody("s1", "milk", 1), 200, "")
}

// A refresh may issue a token while a logout waits for the session, so the
// revocation must count from when the logout gets it.
func TestLogoutIsTimedAfterItsLock(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)
	sale := StartSale(t, s, 1)
	gw := sale.Gateways[0].URL
	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 3)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, route := range []string{"/api/auth/logout", "/api/auth/logout-all"} {
		user := EvalSetup(t, gw, "s1", "milk", 1, 1)[0]
		sid := decodeJWTClaims(t, user.Token).Sid
		tx, pid := lockSessionRow(t, pool, sid)
		done := make(chan int, 1)
		go func() { done <- doLogout(t, gw+route, user.Token, "", nil).StatusCode }()
		waitForBlockedQueries(t, pool, pid, "auth.sessions", 1)
		var released time.Time
		if err := tx.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&released); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		if code := <-done; code != http.StatusNoContent {
			t.Fatalf("%s: want 204, got %d", route, code)
		}
		var revoked time.Time
		if err := pool.QueryRow(t.Context(), `SELECT revoked_at FROM auth.sessions WHERE id = $1`, sid).Scan(&revoked); err != nil {
			t.Fatal(err)
		}
		if revoked.Before(released) {
			t.Fatalf("%s: revoked %s before it held the session", route, released.Sub(revoked))
		}
	}
}
