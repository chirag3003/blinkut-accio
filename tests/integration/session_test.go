package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/postgres"
	"blinkut/internal/redis"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"gopkg.in/yaml.v3"
)

type refreshResp struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

const testAllowedOrigin = "https://shop.blinkut.in"

func TestSessionsRefreshLogoutAndRevocation(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)

	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 6)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	rdb, err := redis.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })

	keyAPriv, keyAPub, _ := WriteTestKeyPEM(t, s.dir, "key-a")
	keyBPriv, keyBPub, _ := WriteTestKeyPEM(t, s.dir, "key-b")

	catalog := s.Start(t, "catalog", InternalAuthEnv()...)
	inventory := s.Start(t, "inventory", append(InternalAuthEnv(),
		"JWKS_REFRESH_INTERVAL=1h",
		"JWKS_UNKNOWN_KEY_COOLDOWN=50ms",
	)...)
	checkout := s.Start(t, "checkout", append(InternalAuthEnv(),
		"INVENTORY_URL="+inventory.URL,
		"JWKS_REFRESH_INTERVAL=1h",
		"JWKS_UNKNOWN_KEY_COOLDOWN=50ms",
	)...)

	const mockCode = "123456"
	gwEnv := append(InternalAuthEnv(),
		"CATALOG_URL="+catalog.URL,
		"INVENTORY_URL="+inventory.URL,
		"CHECKOUT_URL="+checkout.URL,
		"EVAL_ENABLED=true",
		"MOCK_OTP_ENABLED=true",
		"MOCK_OTP_CODE="+mockCode,
		"OTP_RESEND_COOLDOWN=50ms",
		"OTP_PHONE_LIMIT=100",
		"OTP_IP_LIMIT=200",
		"ALLOWED_ORIGIN="+testAllowedOrigin,
		"REVOCATION_SYNC_INTERVAL=10s",
		"REVOCATION_RETRY_INTERVAL=100ms",
		"JWT_SIGNING_KEY_ID=key-a",
		"JWT_SIGNING_KEY_FILE="+keyAPriv,
	)
	gateway := s.Start(t, "gateway", gwEnv...)
	replica := s.Start(t, "gateway", gwEnv...)

	// Point inventory and checkout at the live gateway JWKS now that its port is known.
	inventory.Restart(t, "JWKS_URL="+gateway.URL+"/.well-known/jwks.json")
	checkout.Restart(t, "JWKS_URL="+gateway.URL+"/.well-known/jwks.json")

	// Seed stock once via eval setup so real OTP-signed-in customers can call
	// protected Inventory and Checkout routes through the Gateway.
	EvalSetup(t, gateway.URL, "sess-store", "sess-milk", 1000, 1)

	var (
		sensitiveMu     sync.Mutex
		sensitiveValues []string
	)
	trackSensitive := func(vals ...string) {
		sensitiveMu.Lock()
		sensitiveValues = append(sensitiveValues, vals...)
		sensitiveMu.Unlock()
	}
	trackSensitive(mockCode)

	signInCustomer := func(t *testing.T, gwURL, phone string) (otpVerifyResp, *http.Cookie, auth.Claims) {
		t.Helper()
		trackSensitive(phone)
		ch := requestOTPAfterCooldown(t, gwURL, phone)
		resp, body := doJSON(t, gwURL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("otp/verify %s: want 200, got %d: %s", phone, resp.StatusCode, body)
		}
		var out otpVerifyResp
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		cookie := findCookie(resp, "refresh_token")
		if cookie == nil {
			t.Fatal("missing refresh_token cookie")
		}
		trackSensitive(out.AccessToken, cookie.Value)
		claims := decodeJWTClaims(t, out.AccessToken)
		return out, cookie, claims
	}

	t.Run("openapi documents refresh, logout and logout-all routes", func(t *testing.T) {
		raw, err := os.ReadFile("../../docs/openapi.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Paths map[string]struct {
				Post struct {
					Responses map[string]any `yaml:"responses"`
				} `yaml:"post"`
			} `yaml:"paths"`
		}
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse openapi.yaml: %v", err)
		}
		for path, wantCodes := range map[string][]string{
			"/api/auth/refresh":    {"200", "400", "401", "403", "503"},
			"/api/auth/logout":     {"204", "401", "503"},
			"/api/auth/logout-all": {"204", "401", "503"},
		} {
			item, ok := doc.Paths[path]
			if !ok {
				t.Fatalf("openapi.yaml missing path %s", path)
			}
			for _, code := range wantCodes {
				if _, ok := item.Post.Responses[code]; !ok {
					t.Fatalf("openapi.yaml %s POST missing response %s", path, code)
				}
			}
		}
	})

	t.Run("refresh checks Origin before accepting cookie and rejects invalid cookies while clearing them", func(t *testing.T) {
		_, cookie, claims := signInCustomer(t, gateway.URL, "+919800000001")

		// Missing, wrong, null, trailing-slash, and duplicate Origin headers get 403
		// and must NOT clear the refresh cookie.
		for _, origins := range [][]string{
			nil,
			{"https://evil.example"},
			{"http://shop.blinkut.in"},
			{"null"},
			{testAllowedOrigin + "/"},
			{testAllowedOrigin, "https://evil.example"},
		} {
			resp, _ := doRefresh(t, gateway.URL, cookie, origins, "")
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("origin %v: want 403, got %d", origins, resp.StatusCode)
			}
			if resp.Header.Get("Set-Cookie") != "" {
				t.Fatalf("origin %v must not clear cookie, got Set-Cookie: %s", origins, resp.Header.Get("Set-Cookie"))
			}
		}

		// Non-empty body returns 400 without clearing cookie.
		badBodyResp, _ := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, `{"extra":1}`)
		if badBodyResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("non-empty body: want 400, got %d", badBodyResp.StatusCode)
		}
		if badBodyResp.Header.Get("Set-Cookie") != "" {
			t.Fatalf("non-empty body must not clear cookie")
		}

		// Missing and unknown cookies return 401 and clear the cookie on /api/auth with Max-Age=0.
		for _, badCookie := range []*http.Cookie{nil, {Name: "refresh_token", Value: "unknown-token-value"}} {
			resp, _ := doRefresh(t, gateway.URL, badCookie, []string{testAllowedOrigin}, "")
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("bad cookie %v: want 401, got %d", badCookie, resp.StatusCode)
			}
			assertRefreshCookieCleared(t, resp)
		}

		// Valid refresh succeeds without rotating the cookie or extending expires_at.
		var beforeExp, beforeLastUsed time.Time
		if err := pool.QueryRow(t.Context(), `SELECT expires_at, last_used_at FROM auth.sessions WHERE id = $1`, claims.Sid).Scan(&beforeExp, &beforeLastUsed); err != nil {
			t.Fatal(err)
		}

		resp, body := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("valid refresh: want 200, got %d: %s", resp.StatusCode, body)
		}
		if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("refresh Cache-Control = %q; want no-store", cc)
		}
		if sc := resp.Header.Get("Set-Cookie"); sc != "" {
			t.Fatalf("refresh must not rotate cookie, got Set-Cookie: %s", sc)
		}
		var out refreshResp
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		trackSensitive(out.AccessToken)
		if out.TokenType != "Bearer" || out.ExpiresIn <= 0 || out.ExpiresIn > 900 {
			t.Fatalf("unexpected refresh body: %+v", out)
		}
		newClaims := decodeJWTClaims(t, out.AccessToken)
		if newClaims.Sub != claims.Sub || newClaims.Sid != claims.Sid || newClaims.Jti == claims.Jti {
			t.Fatalf("refreshed JWT claims mismatch: old=%+v new=%+v", claims, newClaims)
		}

		var afterExp, afterLastUsed time.Time
		if err := pool.QueryRow(t.Context(), `SELECT expires_at, last_used_at FROM auth.sessions WHERE id = $1`, claims.Sid).Scan(&afterExp, &afterLastUsed); err != nil {
			t.Fatal(err)
		}
		if !afterExp.Equal(beforeExp) {
			t.Fatalf("refresh extended session expiry from %s to %s", beforeExp, afterExp)
		}
		if afterLastUsed.Before(beforeLastUsed) {
			t.Fatalf("last_used_at moved backwards: %s -> %s", beforeLastUsed, afterLastUsed)
		}

		// Disabled account gets 403 and clears cookie on refresh.
		if _, err := pool.Exec(t.Context(), `UPDATE auth.users SET status = 'DISABLED' WHERE id = $1`, claims.Sub); err != nil {
			t.Fatal(err)
		}
		disResp, _ := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, "")
		if disResp.StatusCode != http.StatusForbidden {
			t.Fatalf("disabled account refresh: want 403, got %d", disResp.StatusCode)
		}
		assertRefreshCookieCleared(t, disResp)
	})

	t.Run("expired refresh token returns 401 and clears cookie, and access exp caps at session expiry", func(t *testing.T) {
		shortGW := s.Start(t, "gateway", append(gwEnv,
			"REFRESH_TOKEN_TTL=2s",
			"JWT_ACCESS_TTL=15m",
		)...)
		defer shortGW.Stop(t)

		out, cookie, claims := signInCustomer(t, shortGW.URL, "+919800000002")
		if out.ExpiresIn > 2 {
			t.Fatalf("initial access token not capped at 2s session expiry: expires_in=%d", out.ExpiresIn)
		}

		// Wait until session absolute expiry passes, then refresh must fail with 401 and clear cookie.
		Eventually(t, 5*time.Second, func() bool {
			r, _ := doRefresh(t, shortGW.URL, cookie, []string{testAllowedOrigin}, "")
			if r.StatusCode == http.StatusUnauthorized {
				assertRefreshCookieCleared(t, r)
				return true
			}
			return false
		})
		_ = claims
	})

	t.Run("concurrent refresh with same token across replicas succeeds with distinct jtis and unchanged expiry", func(t *testing.T) {
		_, cookie, claims := signInCustomer(t, gateway.URL, "+919800000003")

		var beforeExp time.Time
		if err := pool.QueryRow(t.Context(), `SELECT expires_at FROM auth.sessions WHERE id = $1`, claims.Sid).Scan(&beforeExp); err != nil {
			t.Fatal(err)
		}

		// Hold a row lock on the session so all 4 tabs queue behind the lock simultaneously.
		lockTx, holderPID := lockSessionRow(t, pool, claims.Sid)

		const tabs = 4
		type result struct {
			status    int
			setCookie string
			token     string
		}
		results := make(chan result, tabs)
		var wg sync.WaitGroup
		for i := range tabs {
			target := gateway.URL
			if i%2 == 1 {
				target = replica.URL
			}
			wg.Add(1)
			go func(url string) {
				defer wg.Done()
				resp, body := doRefresh(t, url, cookie, []string{testAllowedOrigin}, "")
				var out refreshResp
				_ = json.Unmarshal(body, &out)
				results <- result{status: resp.StatusCode, setCookie: resp.Header.Get("Set-Cookie"), token: out.AccessToken}
			}(target)
		}

		waitForBlockedQueries(t, pool, holderPID, "auth.sessions", tabs)
		if err := lockTx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		close(results)

		jtis := make(map[string]struct{}, tabs)
		for res := range results {
			if res.status != http.StatusOK {
				t.Fatalf("concurrent refresh status = %d; want 200", res.status)
			}
			if res.setCookie != "" {
				t.Fatalf("concurrent refresh rotated cookie: %s", res.setCookie)
			}
			trackSensitive(res.token)
			c := decodeJWTClaims(t, res.token)
			if c.Sub != claims.Sub || c.Sid != claims.Sid {
				t.Fatalf("unexpected claims from concurrent refresh: %+v", c)
			}
			jtis[c.Jti] = struct{}{}

			// Each refreshed token must work on a protected route.
			if code := callProtectedReserve(t, gateway.URL, res.token, "sess-store", "sess-milk", 1); code != http.StatusOK {
				t.Fatalf("refreshed token rejected on protected route: status=%d", code)
			}
		}
		if len(jtis) != tabs {
			t.Fatalf("expected %d distinct jtis, got %d", tabs, len(jtis))
		}
		var afterExp time.Time
		if err := pool.QueryRow(t.Context(), `SELECT expires_at FROM auth.sessions WHERE id = $1`, claims.Sid).Scan(&afterExp); err != nil {
			t.Fatal(err)
		}
		if !afterExp.Equal(beforeExp) {
			t.Fatalf("concurrent refresh changed session expiry: %s -> %s", beforeExp, afterExp)
		}
	})

	t.Run("two devices logout vs logout-all, reuse of old refresh token, forged headers and cross-user isolation", func(t *testing.T) {
		devA, cookieA, _ := signInCustomer(t, gateway.URL, "+919800000004")
		devB, cookieB, _ := signInCustomer(t, gateway.URL, "+919800000004")
		otherUser, cookieOther, _ := signInCustomer(t, gateway.URL, "+919800000005")

		// Other user creates an order so we can verify cross-user ownership denial.
		otherRes := Reserve(t, gateway.URL, otherUser.AccessToken, "", reserveBody("sess-store", "sess-milk", 1), 200, "")
		otherOrder := Checkout(t, gateway.URL, otherUser.AccessToken, "co-other-1", checkoutBody(otherRes.ReservationID), 200, "")

		// Valid JWT from devB cannot access otherUser's order (denied by owning Checkout service).
		GetOrder(t, gateway.URL, devB.AccessToken, otherOrder.ID, 404, "ORDER_NOT_FOUND")

		// Forged identity headers, tampered JWT, wrong audience, and unknown key are refused with 401.
		parts := strings.Split(devA.AccessToken, ".")
		tampered := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString([]byte("bad-sig"))
		if code := callProtectedOrderWithHeaders(t, gateway.URL, tampered, otherOrder.ID, map[string]string{
			"X-User-ID":     otherUser.User.ID,
			"X-Customer-ID": otherUser.User.ID,
		}); code != http.StatusUnauthorized {
			t.Fatalf("tampered JWT with forged identity header: want 401, got %d", code)
		}
		if code := callProtectedOrderWithHeaders(t, gateway.URL, "", otherOrder.ID, map[string]string{
			"X-User-ID": otherUser.User.ID,
		}); code != http.StatusUnauthorized {
			t.Fatalf("forged X-User-ID without JWT: want 401, got %d", code)
		}

		// Logout Device A (even if request tries to target otherUser in body/headers).
		logoutResp := doLogout(t, gateway.URL+"/api/auth/logout", devA.AccessToken,
			fmt.Sprintf(`{"user_id":%q}`, otherUser.User.ID),
			map[string]string{"X-User-ID": otherUser.User.ID},
		)
		if logoutResp.StatusCode != http.StatusNoContent {
			t.Fatalf("logout devA: want 204, got %d", logoutResp.StatusCode)
		}
		if cc := logoutResp.Header.Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("logout Cache-Control = %q; want no-store", cc)
		}
		assertRefreshCookieCleared(t, logoutResp)

		// Device A's access token is immediately refused across protected routes.
		if code := callProtectedReserve(t, gateway.URL, devA.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
			t.Fatalf("revoked devA reserve: want 401, got %d", code)
		}
		devAClaims := decodeJWTClaims(t, devA.AccessToken)
		ttl, err := rdb.TTL(t.Context(), "auth:revoked:"+devAClaims.Sid).Result()
		if err != nil || ttl <= 15*time.Minute || ttl > 15*time.Minute+30*time.Second {
			t.Fatalf("auth:revoked TTL = %s (err=%v); want (15m, 15m30s]", ttl, err)
		}
		if completeTTL, err := rdb.TTL(t.Context(), "auth:revoked:complete").Result(); err != nil || completeTTL != -1 {
			t.Fatalf("auth:revoked:complete TTL = %s (err=%v); want persistent (-1)", completeTTL, err)
		}
		if code := callProtectedOrderWithHeaders(t, gateway.URL, devA.AccessToken, otherOrder.ID, nil); code != http.StatusUnauthorized {
			t.Fatalf("revoked devA getOrder: want 401, got %d", code)
		}
		if r := doLogout(t, gateway.URL+"/api/auth/logout", devA.AccessToken, "", nil); r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("revoked devA second logout: want 401, got %d", r.StatusCode)
		}

		// Reuse of old (revoked) refresh cookie A returns 401 and clears cookie.
		reuseA, _ := doRefresh(t, gateway.URL, cookieA, []string{testAllowedOrigin}, "")
		if reuseA.StatusCode != http.StatusUnauthorized {
			t.Fatalf("reuse revoked refresh cookie A: want 401, got %d", reuseA.StatusCode)
		}
		assertRefreshCookieCleared(t, reuseA)

		// Device B (same user) and otherUser remain unaffected.
		if code := callProtectedReserve(t, gateway.URL, devB.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("devB reserve after devA logout: want 200, got %d", code)
		}
		refB, refBBody := doRefresh(t, gateway.URL, cookieB, []string{testAllowedOrigin}, "")
		if refB.StatusCode != http.StatusOK {
			t.Fatalf("devB refresh after devA logout: want 200, got %d: %s", refB.StatusCode, refBBody)
		}
		GetOrder(t, gateway.URL, otherUser.AccessToken, otherOrder.ID, 200, "")

		// Add Device C for the same user, then logout-all from Device B.
		devC, cookieC, _ := signInCustomer(t, gateway.URL, "+919800000004")
		allResp := doLogout(t, gateway.URL+"/api/auth/logout-all", devB.AccessToken, "", nil)
		if allResp.StatusCode != http.StatusNoContent {
			t.Fatalf("logout-all: want 204, got %d", allResp.StatusCode)
		}
		assertRefreshCookieCleared(t, allResp)

		// Both Device B and Device C access tokens and refresh cookies are refused.
		for _, tok := range []string{devB.AccessToken, devC.AccessToken} {
			if code := callProtectedReserve(t, gateway.URL, tok, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
				t.Fatalf("token after logout-all: want 401, got %d", code)
			}
		}
		for _, ck := range []*http.Cookie{cookieB, cookieC} {
			r, _ := doRefresh(t, gateway.URL, ck, []string{testAllowedOrigin}, "")
			if r.StatusCode != http.StatusUnauthorized {
				t.Fatalf("refresh after logout-all: want 401, got %d", r.StatusCode)
			}
			assertRefreshCookieCleared(t, r)
		}

		// Other customer's session and refresh cookie are still completely intact.
		GetOrder(t, gateway.URL, otherUser.AccessToken, otherOrder.ID, 200, "")
		if r, _ := doRefresh(t, gateway.URL, cookieOther, []string{testAllowedOrigin}, ""); r.StatusCode != http.StatusOK {
			t.Fatalf("other user refresh after logout-all: want 200, got %d", r.StatusCode)
		}
	})

	t.Run("logout racing with refresh enforces both forced lock orders", func(t *testing.T) {
		// Order 1: logout acquires the session lock ahead of refresh.
		t.Run("logout first then refresh", func(t *testing.T) {
			sess, cookie, claims := signInCustomer(t, gateway.URL, "+919800000006")
			lockTx, holderPID := lockSessionRow(t, pool, claims.Sid)

			logoutCh := make(chan int, 1)
			go func() {
				r := doLogout(t, gateway.URL+"/api/auth/logout", sess.AccessToken, "", nil)
				logoutCh <- r.StatusCode
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.sessions", 1)

			type refOut struct {
				resp *http.Response
				body []byte
			}
			refreshCh := make(chan refOut, 1)
			go func() {
				r, b := doRefresh(t, replica.URL, cookie, []string{testAllowedOrigin}, "")
				refreshCh <- refOut{resp: r, body: b}
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.sessions", 2)

			if err := lockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			if code := <-logoutCh; code != http.StatusNoContent {
				t.Fatalf("logout status = %d; want 204", code)
			}
			ro := <-refreshCh
			if ro.resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("refresh after logout locked first: want 401, got %d: %s", ro.resp.StatusCode, ro.body)
			}
			assertRefreshCookieCleared(t, ro.resp)

			if code := callProtectedReserve(t, gateway.URL, sess.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
				t.Fatalf("original JWT after logout: want 401, got %d", code)
			}
		})

		// Order 2: refresh acquires the session lock ahead of logout.
		t.Run("refresh first then logout", func(t *testing.T) {
			sess, cookie, claims := signInCustomer(t, gateway.URL, "+919800000007")
			lockTx, holderPID := lockSessionRow(t, pool, claims.Sid)

			type refOut struct {
				status int
				token  string
			}
			refreshCh := make(chan refOut, 1)
			go func() {
				r, b := doRefresh(t, replica.URL, cookie, []string{testAllowedOrigin}, "")
				var out refreshResp
				_ = json.Unmarshal(b, &out)
				refreshCh <- refOut{status: r.StatusCode, token: out.AccessToken}
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.sessions", 1)

			logoutCh := make(chan int, 1)
			go func() {
				r := doLogout(t, gateway.URL+"/api/auth/logout", sess.AccessToken, "", nil)
				logoutCh <- r.StatusCode
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.sessions", 2)

			if err := lockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			ro := <-refreshCh
			if ro.status != http.StatusOK || ro.token == "" {
				t.Fatalf("refresh locked first: want 200 with token, got %d", ro.status)
			}
			trackSensitive(ro.token)
			if code := <-logoutCh; code != http.StatusNoContent {
				t.Fatalf("logout after refresh: want 204, got %d", code)
			}

			// Once logout returns 204, BOTH the original JWT AND the newly refreshed JWT
			// for that session are immediately refused, and refresh fails.
			for _, tok := range []string{sess.AccessToken, ro.token} {
				if code := callProtectedReserve(t, gateway.URL, tok, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
					t.Fatalf("JWT after racing logout returned 204: want 401, got %d", code)
				}
			}
			if r, _ := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, ""); r.StatusCode != http.StatusUnauthorized {
				t.Fatalf("subsequent refresh after racing logout: want 401, got %d", r.StatusCode)
			} else {
				assertRefreshCookieCleared(t, r)
			}
		})
	})

	t.Run("logout-all serializes with new sign-ins in both forced lock orders", func(t *testing.T) {
		const phone = "+919800000008"
		trackSensitive(phone)

		// Order 1: new sign-in commits ahead of logout-all -> logout-all revokes BOTH.
		t.Run("sign-in first then logout-all revokes both", func(t *testing.T) {
			existing, existingCookie, existingClaims := signInCustomer(t, gateway.URL, phone)
			ch := requestOTPAfterCooldown(t, gateway.URL, phone)

			lockTx, holderPID := lockUserRow(t, pool, existingClaims.Sub)

			type verifyOut struct {
				status int
				token  string
				cookie *http.Cookie
			}
			verifyCh := make(chan verifyOut, 1)
			go func() {
				r, b := doJSON(t, replica.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
				var out otpVerifyResp
				_ = json.Unmarshal(b, &out)
				verifyCh <- verifyOut{status: r.StatusCode, token: out.AccessToken, cookie: findCookie(r, "refresh_token")}
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.users", 1)

			logoutAllCh := make(chan int, 1)
			go func() {
				r := doLogout(t, gateway.URL+"/api/auth/logout-all", existing.AccessToken, "", nil)
				logoutAllCh <- r.StatusCode
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.users", 2)

			if err := lockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			vo := <-verifyCh
			if vo.status != http.StatusOK || vo.token == "" || vo.cookie == nil {
				t.Fatalf("sign-in locked first: want 200, got %d", vo.status)
			}
			trackSensitive(vo.token, vo.cookie.Value)
			if code := <-logoutAllCh; code != http.StatusNoContent {
				t.Fatalf("logout-all after sign-in: want 204, got %d", code)
			}

			for _, tok := range []string{existing.AccessToken, vo.token} {
				if code := callProtectedReserve(t, gateway.URL, tok, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
					t.Fatalf("session token should be revoked by logout-all: want 401, got %d", code)
				}
			}
			for _, ck := range []*http.Cookie{existingCookie, vo.cookie} {
				if r, _ := doRefresh(t, gateway.URL, ck, []string{testAllowedOrigin}, ""); r.StatusCode != http.StatusUnauthorized {
					t.Fatalf("refresh cookie should be revoked by logout-all: want 401, got %d", r.StatusCode)
				}
			}
		})

		// Order 2: logout-all commits ahead of new sign-in -> old revoked, new stays valid.
		t.Run("logout-all first then sign-in keeps new session", func(t *testing.T) {
			existing, existingCookie, existingClaims := signInCustomer(t, gateway.URL, phone)
			ch := requestOTPAfterCooldown(t, gateway.URL, phone)

			lockTx, holderPID := lockUserRow(t, pool, existingClaims.Sub)

			logoutAllCh := make(chan int, 1)
			go func() {
				r := doLogout(t, gateway.URL+"/api/auth/logout-all", existing.AccessToken, "", nil)
				logoutAllCh <- r.StatusCode
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.users", 1)

			type verifyOut struct {
				status int
				token  string
				cookie *http.Cookie
			}
			verifyCh := make(chan verifyOut, 1)
			go func() {
				r, b := doJSON(t, replica.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
				var out otpVerifyResp
				_ = json.Unmarshal(b, &out)
				verifyCh <- verifyOut{status: r.StatusCode, token: out.AccessToken, cookie: findCookie(r, "refresh_token")}
			}()
			waitForBlockedQueries(t, pool, holderPID, "auth.users", 2)

			if err := lockTx.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}

			if code := <-logoutAllCh; code != http.StatusNoContent {
				t.Fatalf("logout-all locked first: want 204, got %d", code)
			}
			vo := <-verifyCh
			if vo.status != http.StatusOK || vo.token == "" || vo.cookie == nil {
				t.Fatalf("sign-in after logout-all: want 200, got %d", vo.status)
			}
			trackSensitive(vo.token, vo.cookie.Value)

			if code := callProtectedReserve(t, gateway.URL, existing.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
				t.Fatalf("old token after logout-all: want 401, got %d", code)
			}
			if r, _ := doRefresh(t, gateway.URL, existingCookie, []string{testAllowedOrigin}, ""); r.StatusCode != http.StatusUnauthorized {
				t.Fatalf("old cookie after logout-all: want 401, got %d", r.StatusCode)
			}
			if code := callProtectedReserve(t, gateway.URL, vo.token, "sess-store", "sess-milk", 1); code != http.StatusOK {
				t.Fatalf("post-logout sign-in token should work: want 200, got %d", code)
			}
			if r, _ := doRefresh(t, gateway.URL, vo.cookie, []string{testAllowedOrigin}, ""); r.StatusCode != http.StatusOK {
				t.Fatalf("post-logout sign-in cookie should refresh: want 200, got %d", r.StatusCode)
			}
		})
	})

	t.Run("redis failure after DB commit returns 503, revocation stands, and write is retried", func(t *testing.T) {
		victim, victimCookie, victimClaims := signInCustomer(t, gateway.URL, "+919800000009")
		active, _, _ := signInCustomer(t, gateway.URL, "+919800000010")

		// Hold session row lock so logout passes Gateway auth+Redis check, enters PG tx,
		// and waits on the row lock while we kill Redis.
		lockTx, holderPID := lockSessionRow(t, pool, victimClaims.Sid)

		logoutCh := make(chan *http.Response, 1)
		go func() {
			logoutCh <- doLogout(t, gateway.URL+"/api/auth/logout", victim.AccessToken, "", nil)
		}()
		waitForBlockedQueries(t, pool, holderPID, "auth.sessions", 1)

		s.KillDependency(t, "redis")
		if err := lockTx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}

		resp := <-logoutCh
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("logout with post-commit redis failure: want 503, got %d", resp.StatusCode)
		}
		if resp.Header.Get("Set-Cookie") != "" {
			t.Fatalf("failed 503 logout must not clear cookie, got: %s", resp.Header.Get("Set-Cookie"))
		}

		// Revocation stands in PostgreSQL immediately: refresh fails with 401 even while Redis is down.
		refResp, _ := doRefresh(t, gateway.URL, victimCookie, []string{testAllowedOrigin}, "")
		if refResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("refresh after 503 logout (DB committed): want 401, got %d", refResp.StatusCode)
		}
		assertRefreshCookieCleared(t, refResp)

		// Guest catalog read skips revocation and stays available while Redis is down,
		// while protected requests fail closed with 503.
		if code := callProtectedReserve(t, gateway.URL, active.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusServiceUnavailable {
			t.Fatalf("protected reserve while redis down: want 503, got %d", code)
		}
		if code := getStatus(t, gateway.URL+"/healthz/catalog"); code != http.StatusOK {
			t.Fatalf("guest catalog read while redis down: want 200, got %d", code)
		}

		// Restart Redis: retry + rebuild restores the committed revocation to Redis.
		s.RestartDependency(t, "redis")

		Eventually(t, 10*time.Second, func() bool {
			return callProtectedReserve(t, gateway.URL, active.AccessToken, "sess-store", "sess-milk", 1) == http.StatusOK
		})
		if code := callProtectedReserve(t, gateway.URL, victim.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
			t.Fatalf("revoked session after redis retry/rebuild: want 401, got %d", code)
		}
	})

	t.Run("redis data loss mid-session fails protected requests closed with 503 until rebuilt, while guest reads stay up", func(t *testing.T) {
		revokedUser, _, _ := signInCustomer(t, gateway.URL, "+919800000011")
		activeUser, _, _ := signInCustomer(t, gateway.URL, "+919800000012")

		if r := doLogout(t, gateway.URL+"/api/auth/logout", revokedUser.AccessToken, "", nil); r.StatusCode != http.StatusNoContent {
			t.Fatalf("logout revokedUser: want 204, got %d", r.StatusCode)
		}

		// Hold an ACCESS EXCLUSIVE lock on auth.sessions so rebuild cannot read PostgreSQL yet.
		blockTx, err := pool.Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := blockTx.Exec(t.Context(), `LOCK TABLE auth.sessions IN ACCESS EXCLUSIVE MODE`); err != nil {
			blockTx.Rollback(t.Context())
			t.Fatal(err)
		}

		// Wipe Redis completely mid-session: Redis is UP and EMPTY, no completeness marker.
		if err := rdb.FlushDB(t.Context()).Err(); err != nil {
			blockTx.Rollback(t.Context())
			t.Fatal(err)
		}

		// BOTH revoked AND active protected requests MUST return 503 (never trust empty Redis!).
		if code := callProtectedReserve(t, gateway.URL, revokedUser.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusServiceUnavailable {
			blockTx.Rollback(t.Context())
			t.Fatalf("revoked user after redis flush before rebuild: want 503, got %d", code)
		}
		if code := callProtectedReserve(t, gateway.URL, activeUser.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusServiceUnavailable {
			blockTx.Rollback(t.Context())
			t.Fatalf("active user after redis flush before rebuild: want 503, got %d", code)
		}
		// Guest catalog read skips revocation check and stays 200.
		if code := getStatus(t, gateway.URL+"/healthz/catalog"); code != http.StatusOK {
			blockTx.Rollback(t.Context())
			t.Fatalf("guest catalog read during missing revocation marker: want 200, got %d", code)
		}

		// Release PostgreSQL lock so rebuild finishes from PostgreSQL.
		if err := blockTx.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}

		// Once rebuilt, active session succeeds and revoked session is refused with 401.
		Eventually(t, 10*time.Second, func() bool {
			return callProtectedReserve(t, gateway.URL, activeUser.AccessToken, "sess-store", "sess-milk", 1) == http.StatusOK
		})
		if code := callProtectedReserve(t, gateway.URL, revokedUser.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
			t.Fatalf("revoked user after rebuild: want 401, got %d", code)
		}
		if code := callProtectedReserve(t, replica.URL, revokedUser.AccessToken, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
			t.Fatalf("revoked user on replica after rebuild: want 401, got %d", code)
		}
	})

	t.Run("manual key rotation verifies both keys during overlap and loses no sessions", func(t *testing.T) {
		sess, cookie, _ := signInCustomer(t, gateway.URL, "+919800000013")
		tokA := sess.AccessToken
		if kid := decodeJWTHeader(t, tokA).Kid; kid != "key-a" {
			t.Fatalf("initial kid = %q; want key-a", kid)
		}
		if code := callProtectedReserve(t, gateway.URL, tokA, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("phase 0 tokA reserve: want 200, got %d", code)
		}

		// Phase 1: publish A+B while signing with A.
		gateway.Restart(t,
			"JWT_SIGNING_KEY_ID=key-a",
			"JWT_SIGNING_KEY_FILE="+keyAPriv,
			"JWT_EXTRA_PUBLIC_KEYS=key-b="+keyBPub,
		)
		assertJWKSKids(t, gateway.URL, "key-a", "key-b")
		if code := callProtectedReserve(t, gateway.URL, tokA, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("phase 1 tokA reserve: want 200, got %d", code)
		}

		// Phase 2: switch signer to B while keeping A in JWKS.
		gateway.Restart(t,
			"JWT_SIGNING_KEY_ID=key-b",
			"JWT_SIGNING_KEY_FILE="+keyBPriv,
			"JWT_EXTRA_PUBLIC_KEYS=key-a="+keyAPub,
		)
		assertJWKSKids(t, gateway.URL, "key-a", "key-b")

		// Refresh using the original session cookie issues a key-b JWT without losing the session.
		refResp, refBody := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, "")
		if refResp.StatusCode != http.StatusOK {
			t.Fatalf("phase 2 refresh: want 200, got %d: %s", refResp.StatusCode, refBody)
		}
		var outB refreshResp
		if err := json.Unmarshal(refBody, &outB); err != nil {
			t.Fatal(err)
		}
		tokB := outB.AccessToken
		trackSensitive(tokB)
		if kid := decodeJWTHeader(t, tokB).Kid; kid != "key-b" {
			t.Fatalf("rotated kid = %q; want key-b", kid)
		}

		// Both key-a and key-b tokens verify across Gateway AND Inventory during overlap.
		if code := callProtectedReserve(t, gateway.URL, tokA, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("phase 2 tokA reserve: want 200, got %d", code)
		}
		if code := callProtectedReserve(t, gateway.URL, tokB, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("phase 2 tokB reserve: want 200, got %d", code)
		}

		// Phase 3: remove A. Old key-a token fails, key-b token succeeds, session cookie still refreshes.
		gateway.Restart(t,
			"JWT_SIGNING_KEY_ID=key-b",
			"JWT_SIGNING_KEY_FILE="+keyBPriv,
			"JWT_EXTRA_PUBLIC_KEYS=",
		)
		assertJWKSKids(t, gateway.URL, "key-b")
		if code := callProtectedReserve(t, gateway.URL, tokA, "sess-store", "sess-milk", 1); code != http.StatusUnauthorized {
			t.Fatalf("phase 3 tokA after A removed: want 401, got %d", code)
		}
		if code := callProtectedReserve(t, gateway.URL, tokB, "sess-store", "sess-milk", 1); code != http.StatusOK {
			t.Fatalf("phase 3 tokB after A removed: want 200, got %d", code)
		}
		refResp2, refBody2 := doRefresh(t, gateway.URL, cookie, []string{testAllowedOrigin}, "")
		if refResp2.StatusCode != http.StatusOK {
			t.Fatalf("phase 3 refresh with original session: want 200, got %d: %s", refResp2.StatusCode, refBody2)
		}
	})

	t.Run("tokens, cookies, codes and phones never appear in gateway logs", func(t *testing.T) {
		for _, p := range []*Process{gateway, replica} {
			logs := p.Logs(t)
			for _, secret := range sensitiveValues {
				if secret != "" && bytes.Contains(logs, []byte(secret)) {
					t.Fatalf("sensitive value leaked in %s logs", p.name)
				}
			}
		}
	})
}

func doRefresh(t *testing.T, gwURL string, cookie *http.Cookie, origins []string, body string) (*http.Response, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwURL+"/api/auth/refresh", rdr)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range origins {
		req.Header.Add("Origin", o)
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	validateLive(t, resp, b)
	return resp, b
}

func doLogout(t *testing.T, url, token, body string, extraHeaders map[string]string) *http.Response {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	validateLive(t, resp, raw)
	return resp
}

func callProtectedReserve(t *testing.T, gwURL, token, storeID, productID string, qty int) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwURL+"/api/cart/reserve", strings.NewReader(reserveBody(storeID, productID, qty)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func callProtectedOrderWithHeaders(t *testing.T, gwURL, token, orderID string, extra map[string]string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gwURL+"/api/orders/"+orderID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func getStatus(t *testing.T, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func assertRefreshCookieCleared(t *testing.T, resp *http.Response) {
	t.Helper()
	raw := strings.ToLower(resp.Header.Get("Set-Cookie"))
	for _, want := range []string{"refresh_token=;", "path=/api/auth", "max-age=0", "httponly", "secure", "samesite=strict"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("expected cleared refresh cookie containing %q, got Set-Cookie: %q", want, resp.Header.Get("Set-Cookie"))
		}
	}
}

func decodeJWTClaims(t *testing.T, tok string) auth.Claims {
	t.Helper()
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("malformed JWT")
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var c auth.Claims
	if err := json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func decodeJWTHeader(t *testing.T, tok string) auth.Header {
	t.Helper()
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("malformed JWT")
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	var h auth.Header
	if err := json.Unmarshal(b, &h); err != nil {
		t.Fatal(err)
	}
	return h
}

func assertJWKSKids(t *testing.T, gwURL string, wantKids ...string) {
	t.Helper()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(gwURL + "/.well-known/jwks.json")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("jwks status=%d err=%v", resp.StatusCode, err)
	}
	var doc auth.JWKS
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Keys) != len(wantKids) {
		t.Fatalf("jwks keys=%d want=%d (%s)", len(doc.Keys), len(wantKids), body)
	}
	got := make(map[string]bool, len(doc.Keys))
	for _, k := range doc.Keys {
		got[k.Kid] = true
	}
	for _, k := range wantKids {
		if !got[k] {
			t.Fatalf("jwks missing kid %q: %s", k, body)
		}
	}
}

func lockSessionRow(t *testing.T, pool *pgxpool.Pool, sid string) (pgx.Tx, int) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var pid int
	var id uuid.UUID
	if err := tx.QueryRow(t.Context(), `SELECT pg_backend_pid(), id FROM auth.sessions WHERE id = $1 FOR UPDATE`, sid).Scan(&pid, &id); err != nil {
		tx.Rollback(t.Context())
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx, pid
}

func lockUserRow(t *testing.T, pool *pgxpool.Pool, uid string) (pgx.Tx, int) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var pid int
	var id uuid.UUID
	if err := tx.QueryRow(t.Context(), `SELECT pg_backend_pid(), id FROM auth.users WHERE id = $1 FOR UPDATE`, uid).Scan(&pid, &id); err != nil {
		tx.Rollback(t.Context())
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx, pid
}

func waitForBlockedQueries(t *testing.T, pool *pgxpool.Pool, holderPID int, table string, want int) {
	t.Helper()
	Eventually(t, 5*time.Second, func() bool {
		var n int
		err := pool.QueryRow(t.Context(), `
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> $1
			  AND array_length(pg_blocking_pids(pid), 1) > 0
			  AND query ILIKE $2`,
			holderPID, "%"+table+"%",
		).Scan(&n)
		return err == nil && n >= want
	})
}
