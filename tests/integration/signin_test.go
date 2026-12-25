package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/postgres"
	"blinkut/internal/redis"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

type otpChallengeResp struct {
	ChallengeID string `json:"challenge_id"`
	ExpiresIn   int    `json:"expires_in"`
	ResendAfter int    `json:"resend_after"`
}

type otpVerifyResp struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
	User        struct {
		ID        string  `json:"id"`
		Name      *string `json:"name"`
		IsNewUser bool    `json:"is_new_user"`
	} `json:"user"`
}

func TestSignIn(t *testing.T) {
	t.Parallel()
	s := NewStackWithoutBroker(t)

	pool, err := postgres.Open(t.Context(), s.DatabaseURL, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	rdb, err := redis.Open(t.Context(), s.RedisURL, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })

	t.Run("openapi documents OTP routes", func(t *testing.T) {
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
			"/api/auth/otp/request": {"200", "400", "429", "503"},
			"/api/auth/otp/verify":  {"200", "400", "401", "403", "429", "503"},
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

	t.Run("gateway refuses to start without a configured JWT signing key", func(t *testing.T) {
		cmd := exec.CommandContext(t.Context(), s.dir+"/gateway")
		cmd.Env = []string{
			"HTTP_ADDR=127.0.0.1:0",
			"DATABASE_URL=" + s.DatabaseURL,
			"REDIS_URL=" + s.RedisURL,
			"OTP_HMAC_SECRET=0123456789abcdef0123456789abcdef",
		}
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected gateway to fail startup without signing key; output: %s", out)
		}
		if !strings.Contains(string(out), "JWT_SIGNING_KEY_FILE") {
			t.Fatalf("expected clear signing key error, got: %s", out)
		}
	})

	t.Run("mock delivery disabled by default returns 503 for valid phone and 400 for invalid", func(t *testing.T) {
		gwNoMock := s.Start(t, "gateway")
		resp, _ := doJSON(t, gwNoMock.URL+"/api/auth/otp/request", `{"phone":"+919876543210"}`)
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("mock off valid phone: want 503, got %d", resp.StatusCode)
		}
		resp, _ = doJSON(t, gwNoMock.URL+"/api/auth/otp/request", `{"phone":"invalid"}`)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("mock off invalid phone: want 400, got %d", resp.StatusCode)
		}
		gwNoMock.Stop(t)
	})

	const mockCode = "007420"
	gateway := s.Start(t, "gateway", "MOCK_OTP_ENABLED=true", "MOCK_OTP_CODE="+mockCode)
	replica := s.Start(t, "gateway", "MOCK_OTP_ENABLED=true", "MOCK_OTP_CODE="+mockCode)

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

	t.Run("invalid phones and malformed requests return 400", func(t *testing.T) {
		for _, body := range []string{
			`{not json`,
			`{}`,
			`{"phone":""}`,
			`{"phone":"12345"}`,
			`{"phone":"+915876543210"}`,
			`{"phone":"+919876543210","extra":true}`,
		} {
			resp, _ := doJSON(t, gateway.URL+"/api/auth/otp/request", body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("otp/request %s: want 400, got %d", body, resp.StatusCode)
			}
		}
		for _, body := range []string{
			`{not json`,
			`{"challenge_id":"not-a-uuid","otp":"007420"}`,
			`{"challenge_id":"` + uuid.NewString() + `","otp":"12345"}`,
			`{"challenge_id":"` + uuid.NewString() + `","otp":"abcdef"}`,
			`{"challenge_id":"` + uuid.NewString() + `","otp":"007420","extra":1}`,
		} {
			resp, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", body)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("otp/verify %s: want 400, got %d", body, resp.StatusCode)
			}
		}
	})

	const primaryPhoneRaw = "+91 98765-43210"
	const primaryPhoneE164 = "+919876543210"
	trackSensitive(primaryPhoneRaw, primaryPhoneE164, "9876543210")

	var firstUserID string
	var firstSID string
	t.Run("new customer sign-in issues JWT, refresh cookie, digest-only storage and digested Redis keys", func(t *testing.T) {
		resp, body := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"`+primaryPhoneRaw+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("otp/request: want 200, got %d: %s", resp.StatusCode, body)
		}
		if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("otp/request Cache-Control = %q; want no-store", cc)
		}
		if bytes.Contains(body, []byte(mockCode)) {
			t.Fatalf("OTP code leaked in request response: %s", body)
		}
		assertRateLimitHeaders(t, resp, 5, 4)

		var ch otpChallengeResp
		if err := json.Unmarshal(body, &ch); err != nil {
			t.Fatal(err)
		}
		if _, err := uuid.Parse(ch.ChallengeID); err != nil {
			t.Fatalf("challenge_id not UUID: %q", ch.ChallengeID)
		}
		if ch.ExpiresIn != 300 || ch.ResendAfter != 30 {
			t.Fatalf("unexpected defaults: expires_in=%d resend_after=%d", ch.ExpiresIn, ch.ResendAfter)
		}

		// Redis keys must use a phone digest, never the raw phone number.
		keys, err := rdb.Keys(t.Context(), "auth:*").Result()
		if err != nil {
			t.Fatal(err)
		}
		var hasActive, hasCooldown, hasPhoneLimit, hasOTP bool
		for _, k := range keys {
			if strings.Contains(k, "9876543210") {
				t.Fatalf("raw phone leaked into Redis key: %s", k)
			}
			switch {
			case strings.HasPrefix(k, "auth:active:"):
				hasActive = true
			case strings.HasPrefix(k, "auth:cooldown:"):
				hasCooldown = true
			case strings.HasPrefix(k, "auth:limit:phone:"):
				hasPhoneLimit = true
			case k == "auth:otp:"+ch.ChallengeID:
				hasOTP = true
			}
		}
		if !hasActive || !hasCooldown || !hasPhoneLimit || !hasOTP {
			t.Fatalf("missing expected Redis keys; got %v", keys)
		}

		vResp, vBody := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if vResp.StatusCode != http.StatusOK {
			t.Fatalf("otp/verify: want 200, got %d: %s", vResp.StatusCode, vBody)
		}
		if cc := vResp.Header.Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("otp/verify Cache-Control = %q; want no-store", cc)
		}
		if bytes.Contains(vBody, []byte(mockCode)) {
			t.Fatalf("OTP code leaked in verify response: %s", vBody)
		}

		var out otpVerifyResp
		if err := json.Unmarshal(vBody, &out); err != nil {
			t.Fatal(err)
		}
		if out.TokenType != "Bearer" || out.ExpiresIn != 900 || out.User.Name != nil || !out.User.IsNewUser {
			t.Fatalf("unexpected verify body: %+v", out)
		}
		if _, err := uuid.Parse(out.User.ID); err != nil {
			t.Fatalf("user.id not UUID: %q", out.User.ID)
		}
		firstUserID = out.User.ID
		trackSensitive(out.AccessToken)

		cookie := findCookie(vResp, "refresh_token")
		if cookie == nil {
			t.Fatal("missing refresh_token cookie")
		}
		if !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode || cookie.Path != "/api/auth" || cookie.MaxAge <= 0 {
			t.Fatalf("unexpected refresh cookie attributes: %+v", cookie)
		}
		rawRefresh, err := base64.RawURLEncoding.DecodeString(cookie.Value)
		if err != nil || len(rawRefresh) != 32 {
			t.Fatalf("refresh cookie must be 32 random bytes base64url: len=%d err=%v", len(rawRefresh), err)
		}
		trackSensitive(cookie.Value)
		if bytes.Contains(vBody, []byte(cookie.Value)) {
			t.Fatal("refresh token leaked into JSON response body")
		}

		// Verify access JWT via Gateway's published JWKS and inspect claims.
		vCtx, stopVerifier := context.WithCancel(t.Context())
		defer stopVerifier()
		verifier := auth.NewJWKSVerifier(vCtx, auth.VerifierConfig{
			JWKSURL:            gateway.URL + "/.well-known/jwks.json",
			RefreshInterval:    time.Hour,
			MinRefreshInterval: 50 * time.Millisecond,
			HTTPTimeout:        3 * time.Second,
			ClockSkew:          30 * time.Second,
		})
		claims, err := verifier.Verify(t.Context(), out.AccessToken)
		if err != nil {
			t.Fatalf("JWT verification failed: %v", err)
		}
		if claims.Sub != out.User.ID || claims.Iss != "blinkut" || claims.Aud != "blinkut-api" || claims.Role != "customer" {
			t.Fatalf("unexpected JWT claims: %+v", claims)
		}
		if claims.Exp-claims.Iat != 900 {
			t.Fatalf("unexpected JWT lifetime: exp-iat=%d", claims.Exp-claims.Iat)
		}
		firstSID = claims.Sid
		parts := strings.Split(out.AccessToken, ".")
		payloadBytes, _ := base64.RawURLEncoding.DecodeString(parts[1])
		if bytes.Contains(payloadBytes, []byte("9876543210")) {
			t.Fatalf("phone number leaked into JWT payload: %s", payloadBytes)
		}

		// Verify only SHA-256 digest of refresh token is stored in auth.sessions.
		var storedHash []byte
		if err := pool.QueryRow(t.Context(),
			`SELECT refresh_token_hash FROM auth.sessions WHERE id = $1 AND user_id = $2`,
			firstSID, firstUserID,
		).Scan(&storedHash); err != nil {
			t.Fatal(err)
		}
		wantHash := sha256.Sum256([]byte(cookie.Value))
		if !bytes.Equal(storedHash, wantHash[:]) {
			t.Fatal("auth.sessions.refresh_token_hash does not match SHA-256 of cookie value")
		}

		// Correct code works only once.
		replay, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if replay.StatusCode != http.StatusUnauthorized {
			t.Fatalf("replayed OTP: want 401, got %d", replay.StatusCode)
		}
	})

	// Start a gateway with short cooldown/TTL for resend, expiry, returning/disabled and limit tests.
	fastGW := s.Start(t, "gateway",
		"MOCK_OTP_ENABLED=true",
		"MOCK_OTP_CODE="+mockCode,
		"OTP_RESEND_COOLDOWN=150ms",
		"OTP_TTL=350ms",
	)

	t.Run("returning customer preserves profile and disabled account gets 403", func(t *testing.T) {
		if _, err := pool.Exec(t.Context(), `UPDATE auth.users SET name = 'Ananya Rao' WHERE id = $1`, firstUserID); err != nil {
			t.Fatal(err)
		}
		// Clear cooldown from default-30s gateway so we can immediately request via fastGW.
		clearKeys(t, rdb, "auth:cooldown:*")

		// Use bare 10-digit Indian mobile form; must normalize to the same account.
		resp, body := doJSON(t, fastGW.URL+"/api/auth/otp/request", `{"phone":"9876543210"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("returning user otp/request: want 200, got %d: %s", resp.StatusCode, body)
		}
		var ch otpChallengeResp
		if err := json.Unmarshal(body, &ch); err != nil {
			t.Fatal(err)
		}

		vResp, vBody := doJSON(t, fastGW.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if vResp.StatusCode != http.StatusOK {
			t.Fatalf("returning user otp/verify: want 200, got %d: %s", vResp.StatusCode, vBody)
		}
		var out otpVerifyResp
		if err := json.Unmarshal(vBody, &out); err != nil {
			t.Fatal(err)
		}
		trackSensitive(out.AccessToken)
		if c := findCookie(vResp, "refresh_token"); c != nil {
			trackSensitive(c.Value)
		}
		if out.User.ID != firstUserID || out.User.IsNewUser || out.User.Name == nil || *out.User.Name != "Ananya Rao" {
			t.Fatalf("returning user profile mismatch: %+v", out.User)
		}

		var sessionCount int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM auth.sessions WHERE user_id = $1`, firstUserID).Scan(&sessionCount); err != nil {
			t.Fatal(err)
		}
		if sessionCount != 2 {
			t.Fatalf("expected 2 independent sessions, got %d", sessionCount)
		}

		// Disable account: OTP request still looks identical (no DB lookup), verify gets 403.
		if _, err := pool.Exec(t.Context(), `UPDATE auth.users SET status = 'DISABLED' WHERE id = $1`, firstUserID); err != nil {
			t.Fatal(err)
		}
		ch = requestOTPAfterCooldown(t, fastGW.URL, primaryPhoneE164)
		dResp, _ := doJSON(t, fastGW.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if dResp.StatusCode != http.StatusForbidden {
			t.Fatalf("disabled account verify: want 403, got %d", dResp.StatusCode)
		}
		if findCookie(dResp, "refresh_token") != nil {
			t.Fatal("disabled account must not receive refresh cookie")
		}
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM auth.sessions WHERE user_id = $1`, firstUserID).Scan(&sessionCount); err != nil {
			t.Fatal(err)
		}
		if sessionCount != 2 {
			t.Fatalf("disabled account must not create session; got %d", sessionCount)
		}
	})

	t.Run("resend cooldown, resend invalidation and OTP expiry", func(t *testing.T) {
		const phone = "+919111111111"
		trackSensitive(phone, "9111111111")

		resp, body := doJSON(t, fastGW.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("first request: want 200, got %d: %s", resp.StatusCode, body)
		}
		var first otpChallengeResp
		if err := json.Unmarshal(body, &first); err != nil {
			t.Fatal(err)
		}

		// Immediate resend hits cooldown (429 with Retry-After and rate-limit headers).
		cool, _ := doJSON(t, fastGW.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if cool.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("cooldown resend: want 429, got %d", cool.StatusCode)
		}
		assertRetryAfter(t, cool)
		assertRateLimitHeaders(t, cool, 1, 0)

		// Resend after cooldown succeeds and supersedes the earlier challenge.
		second := requestOTPAfterCooldown(t, fastGW.URL, phone)
		if second.ChallengeID == first.ChallengeID {
			t.Fatal("resend returned the same challenge ID")
		}
		oldResp, _ := doJSON(t, fastGW.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, first.ChallengeID, mockCode))
		if oldResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("superseded challenge: want 401, got %d", oldResp.StatusCode)
		}
		newResp, newBody := doJSON(t, fastGW.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, second.ChallengeID, mockCode))
		if newResp.StatusCode != http.StatusOK {
			t.Fatalf("resent challenge: want 200, got %d: %s", newResp.StatusCode, newBody)
		}
		var verified otpVerifyResp
		if json.Unmarshal(newBody, &verified) == nil {
			trackSensitive(verified.AccessToken)
		}
		if c := findCookie(newResp, "refresh_token"); c != nil {
			trackSensitive(c.Value)
		}

		// Challenge expires after OTP_TTL.
		expiring := requestOTPAfterCooldown(t, fastGW.URL, phone)
		Eventually(t, 5*time.Second, func() bool {
			n, err := rdb.Exists(t.Context(), "auth:otp:"+expiring.ChallengeID).Result()
			return err == nil && n == 0
		})
		expResp, _ := doJSON(t, fastGW.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, expiring.ChallengeID, mockCode))
		if expResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expired challenge: want 401, got %d", expResp.StatusCode)
		}
	})

	t.Run("three wrong attempts invalidate the challenge", func(t *testing.T) {
		const phone = "+919222222222"
		trackSensitive(phone, "9222222222")

		resp, body := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request: want 200, got %d: %s", resp.StatusCode, body)
		}
		var ch otpChallengeResp
		if err := json.Unmarshal(body, &ch); err != nil {
			t.Fatal(err)
		}
		for attempt := 1; attempt <= 2; attempt++ {
			r, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":"999999"}`, ch.ChallengeID))
			if r.StatusCode != http.StatusUnauthorized {
				t.Fatalf("wrong attempt %d: want 401, got %d", attempt, r.StatusCode)
			}
		}
		third, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":"999999"}`, ch.ChallengeID))
		if third.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("3rd wrong attempt: want 429, got %d", third.StatusCode)
		}
		assertRetryAfter(t, third)
		assertRateLimitHeaders(t, third, 3, 0)

		// Even the right code fails once invalidated.
		fourth, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if fourth.StatusCode != http.StatusUnauthorized {
			t.Fatalf("verify after exhaustion: want 401, got %d", fourth.StatusCode)
		}
	})

	t.Run("phone limit (5/15m) and IP limit (30/15m) return 429 with rate-limit headers", func(t *testing.T) {
		clearKeys(t, rdb, "auth:limit:ip:*")
		const phone = "+919333333333"
		trackSensitive(phone, "9333333333")

		for i := range 5 {
			var resp *http.Response
			Eventually(t, 5*time.Second, func() bool {
				r, _ := doJSON(t, fastGW.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
				if r.StatusCode == http.StatusOK {
					resp = r
					return true
				}
				return false
			})
			assertRateLimitHeaders(t, resp, 5, 4-i)
		}
		// 6th request using alternate format of the same phone must be rate-limited.
		sixth, _ := doJSON(t, fastGW.URL+"/api/auth/otp/request", `{"phone":"0091 93333 33333"}`)
		if sixth.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("6th phone request: want 429, got %d", sixth.StatusCode)
		}
		assertRetryAfter(t, sixth)
		assertRateLimitHeaders(t, sixth, 5, 0)

		// Reset IP counter and verify exact default 30/15m IP limit across distinct phones.
		clearKeys(t, rdb, "auth:limit:ip:*")
		for i := 1; i <= 30; i++ {
			p := fmt.Sprintf("+91944000%04d", i)
			r, body := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"`+p+`"}`)
			if r.StatusCode != http.StatusOK {
				t.Fatalf("IP request %d: want 200, got %d: %s", i, r.StatusCode, body)
			}
		}
		over, _ := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"+919440000031"}`)
		if over.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("31st IP request: want 429, got %d", over.StatusCode)
		}
		assertRetryAfter(t, over)
		assertRateLimitHeaders(t, over, 30, 0)

		clearKeys(t, rdb, "auth:limit:ip:*")
	})

	t.Run("concurrent verifications across replicas produce one session and one account", func(t *testing.T) {
		const phone = "+919555555555"
		trackSensitive(phone, "9555555555")

		resp, body := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request: want 200, got %d: %s", resp.StatusCode, body)
		}
		var ch otpChallengeResp
		if err := json.Unmarshal(body, &ch); err != nil {
			t.Fatal(err)
		}

		const racers = 10
		start := make(chan struct{})
		results := make(chan int, racers)
		var wg sync.WaitGroup
		for i := range racers {
			target := gateway.URL
			if i%2 == 1 {
				target = replica.URL
			}
			wg.Add(1)
			go func(url string) {
				defer wg.Done()
				<-start
				r, b := doJSON(t, url+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
				if r.StatusCode == http.StatusOK {
					var v otpVerifyResp
					if json.Unmarshal(b, &v) == nil {
						trackSensitive(v.AccessToken)
					}
					if c := findCookie(r, "refresh_token"); c != nil {
						trackSensitive(c.Value)
					}
				}
				results <- r.StatusCode
			}(target)
		}
		close(start)
		wg.Wait()
		close(results)

		var okCount, unauthCount int
		for code := range results {
			switch code {
			case http.StatusOK:
				okCount++
			case http.StatusUnauthorized:
				unauthCount++
			default:
				t.Fatalf("unexpected concurrent verify status: %d", code)
			}
		}
		if okCount != 1 || unauthCount != racers-1 {
			t.Fatalf("concurrent verify counts: ok=%d unauth=%d; want 1 and %d", okCount, unauthCount, racers-1)
		}

		var users, sessions int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM auth.users WHERE phone = $1`, phone).Scan(&users); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(t.Context(),
			`SELECT count(*) FROM auth.sessions s JOIN auth.users u ON u.id = s.user_id WHERE u.phone = $1`,
			phone,
		).Scan(&sessions); err != nil {
			t.Fatal(err)
		}
		if users != 1 || sessions != 1 {
			t.Fatalf("expected 1 user and 1 session for %s, got users=%d sessions=%d", phone, users, sessions)
		}
	})

	t.Run("persistence failure after consumption returns 503 and requires a new code", func(t *testing.T) {
		const phone = "+919666666666"
		trackSensitive(phone, "9666666666")

		// Use the default 5-minute TTL gateway so the 401 after recovery proves
		// consumption rather than TTL expiry.
		resp, body := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request: want 200, got %d: %s", resp.StatusCode, body)
		}
		var ch otpChallengeResp
		if err := json.Unmarshal(body, &ch); err != nil {
			t.Fatal(err)
		}

		s.KillDependency(t, "postgres")
		// Requesting an OTP must still work without PostgreSQL.
		pgDownReq, _ := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"+919666666667"}`)
		if pgDownReq.StatusCode != http.StatusOK {
			t.Fatalf("otp/request with postgres down: want 200, got %d", pgDownReq.StatusCode)
		}

		// Verify consumes the code in Redis, then fails persisting in PostgreSQL -> 503.
		vResp, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if vResp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("verify with postgres down: want 503, got %d", vResp.StatusCode)
		}

		s.RestartDependency(t, "postgres")

		// Same challenge was already consumed, so retrying returns 401.
		retryResp, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if retryResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("retry consumed challenge after postgres recovery: want 401, got %d", retryResp.StatusCode)
		}

		// A fresh challenge succeeds.
		clearKeys(t, rdb, "auth:cooldown:*")
		fresh := requestOTPAfterCooldown(t, gateway.URL, phone)
		okResp, okBody := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, fresh.ChallengeID, mockCode))
		if okResp.StatusCode != http.StatusOK {
			t.Fatalf("fresh verify after postgres recovery: want 200, got %d: %s", okResp.StatusCode, okBody)
		}
		var v otpVerifyResp
		if json.Unmarshal(okBody, &v) == nil {
			trackSensitive(v.AccessToken)
		}
		if c := findCookie(okResp, "refresh_token"); c != nil {
			trackSensitive(c.Value)
		}
	})

	t.Run("redis outage fails sign-in closed with 503 and recovers", func(t *testing.T) {
		s.KillDependency(t, "redis")

		reqResp, _ := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"+919777777777"}`)
		if reqResp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("otp/request with redis down: want 503, got %d", reqResp.StatusCode)
		}
		verResp, _ := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, uuid.NewString(), mockCode))
		if verResp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("otp/verify with redis down: want 503, got %d", verResp.StatusCode)
		}

		s.RestartDependency(t, "redis")

		var ch otpChallengeResp
		Eventually(t, 10*time.Second, func() bool {
			r, b := doJSON(t, gateway.URL+"/api/auth/otp/request", `{"phone":"+919777777777"}`)
			if r.StatusCode != http.StatusOK {
				return false
			}
			return json.Unmarshal(b, &ch) == nil && ch.ChallengeID != ""
		})
		vResp, vBody := doJSON(t, gateway.URL+"/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, mockCode))
		if vResp.StatusCode != http.StatusOK {
			t.Fatalf("verify after redis recovery: want 200, got %d: %s", vResp.StatusCode, vBody)
		}
		trackSensitive("+919777777777", "9777777777")
		var v otpVerifyResp
		if json.Unmarshal(vBody, &v) == nil {
			trackSensitive(v.AccessToken)
		}
		if c := findCookie(vResp, "refresh_token"); c != nil {
			trackSensitive(c.Value)
		}
	})

	t.Run("codes, tokens, cookies and phone numbers never appear in gateway logs", func(t *testing.T) {
		for _, p := range []*Process{gateway, replica, fastGW} {
			logs := p.Logs(t)
			for _, secret := range sensitiveValues {
				if secret != "" && bytes.Contains(logs, []byte(secret)) {
					t.Fatalf("sensitive value leaked in %s logs", p.name)
				}
			}
		}
	})
}

func doJSON(t *testing.T, url, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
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

func findCookie(resp *http.Response, name string) *http.Cookie {
	for _, c := range resp.Cookies() {
		if c.Name == name {
			return c
		}
	}
	return nil
}

func assertRetryAfter(t *testing.T, resp *http.Response) {
	t.Helper()
	n, err := strconv.Atoi(resp.Header.Get("Retry-After"))
	if err != nil || n < 1 {
		t.Fatalf("Retry-After = %q; want integer >= 1", resp.Header.Get("Retry-After"))
	}
}

func assertRateLimitHeaders(t *testing.T, resp *http.Response, wantLimit, wantRemaining int) {
	t.Helper()
	if got := resp.Header.Get("X-RateLimit-Limit"); got != strconv.Itoa(wantLimit) {
		t.Fatalf("X-RateLimit-Limit = %q; want %d", got, wantLimit)
	}
	if got := resp.Header.Get("X-RateLimit-Remaining"); got != strconv.Itoa(wantRemaining) {
		t.Fatalf("X-RateLimit-Remaining = %q; want %d", got, wantRemaining)
	}
	reset, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64)
	if err != nil || reset < time.Now().Unix() {
		t.Fatalf("X-RateLimit-Reset = %q; want unix timestamp >= now", resp.Header.Get("X-RateLimit-Reset"))
	}
}

func requestOTPAfterCooldown(t *testing.T, gatewayURL, phone string) otpChallengeResp {
	t.Helper()
	var ch otpChallengeResp
	Eventually(t, 5*time.Second, func() bool {
		r, b := doJSON(t, gatewayURL+"/api/auth/otp/request", `{"phone":"`+phone+`"}`)
		if r.StatusCode != http.StatusOK {
			return false
		}
		return json.Unmarshal(b, &ch) == nil && ch.ChallengeID != ""
	})
	return ch
}

func clearKeys(t *testing.T, rdb *goredis.Client, pattern string) {
	t.Helper()
	keys, err := rdb.Keys(t.Context(), pattern).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) > 0 {
		if err := rdb.Del(t.Context(), keys...).Err(); err != nil {
			t.Fatal(err)
		}
	}
}
