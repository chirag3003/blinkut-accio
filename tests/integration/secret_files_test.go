package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// dockerfileNonRootUser reads the USER directive from the repository Dockerfile
// so the non-root container test always runs as the image's configured UID:GID.
func dockerfileNonRootUser(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^USER\s+(\S+)\s*$`).FindSubmatch(raw)
	if m == nil {
		t.Fatal("Dockerfile has no USER directive")
	}
	user := string(m[1])
	if user == "0" || user == "0:0" || user == "root" {
		t.Fatalf("Dockerfile USER must be non-root, got %q", user)
	}
	return user
}

// buildStaticServices compiles CGO_ENABLED=0 service binaries matching the
// Dockerfile build so they execute directly inside an Alpine container.
func buildStaticServices(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-p", "2", "-o", dir+"/", "./services/...")
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOMAXPROCS=2")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build static services: %v\n%s", err, out)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.Chmod(filepath.Join(dir, e.Name()), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

type containerService struct {
	name, cname, addr, url string
	t                      *testing.T
	stopped                bool
}

func startNonRootService(t *testing.T, containerName, user, staticBins, secretsDir, service, addr string, env ...string) *containerService {
	t.Helper()
	args := []string{
		"run", "-d",
		"--name", containerName,
		"--user", user,
		"--network", "host",
		"-v", staticBins + ":/usr/local/bin/blinkut:ro",
		"-v", secretsDir + ":/run/secrets:ro",
		"--entrypoint", "/usr/local/bin/blinkut/" + service,
		"-e", "GOMAXPROCS=2",
	}
	if addr != "" {
		args = append(args, "-e", "HTTP_ADDR="+addr)
	}
	for _, kv := range env {
		args = append(args, "-e", kv)
	}
	args = append(args, "redis:8-alpine")

	startCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(startCtx, "docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("start container %s (%s): %v\n%s", containerName, service, err, out)
	}

	cs := &containerService{name: service, cname: containerName, addr: addr, t: t}
	if addr != "" {
		cs.url = "http://" + addr
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("container %s logs:\n%s", cs.cname, cs.logs(t))
		}
		cs.remove()
	})

	Eventually(t, 20*time.Second, func() bool {
		raw := cs.logs(t)
		for _, line := range bytes.Split(raw, []byte("\n")) {
			var event struct{ Message string }
			if json.Unmarshal(line, &event) == nil && event.Message == "ready" {
				return true
			}
		}
		inspectCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		status, err := exec.CommandContext(inspectCtx, "docker", "inspect", "-f", "{{.State.Running}}", cs.cname).Output()
		if err == nil && strings.TrimSpace(string(status)) == "false" {
			t.Fatalf("container %s (%s) exited before ready:\n%s", cs.cname, cs.name, raw)
		}
		return false
	})
	return cs
}

func (cs *containerService) logs(t *testing.T) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "logs", cs.cname).CombinedOutput()
	if err != nil {
		t.Fatalf("docker logs %s: %v\n%s", cs.cname, err, out)
	}
	return out
}

func (cs *containerService) remove() {
	if cs.stopped {
		return
	}
	cs.stopped = true
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, "docker", "rm", "-fv", cs.cname).Run()
}

func writeModeFile(t *testing.T, dir, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	return path
}

func TestSecretFiles(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	nonRootUser := dockerfileNonRootUser(t)
	staticBins := buildStaticServices(t)

	secretsDir := t.TempDir()
	if err := os.Chmod(secretsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Unique secrets written only to files (with trailing LF / CRLF), readable
	// by the image's non-root user.
	otpSecret := "otp-file-" + rand.Text() + rand.Text()
	paySecret := "pay-file-" + rand.Text()
	gwSecret := "int-gw-" + rand.Text()
	invSecret := "int-inv-" + rand.Text()
	coSecret := "int-co-" + rand.Text()
	catSecret := "int-cat-" + rand.Text()

	dbFile := writeModeFile(t, secretsDir, "database_url", s.DatabaseURL+"\n", 0o444)
	writeModeFile(t, secretsDir, "redis_url", s.RedisURL+"\r\n", 0o444)
	rmqFile := writeModeFile(t, secretsDir, "rabbitmq_url", s.RabbitMQURL+"\n", 0o444)
	writeModeFile(t, secretsDir, "otp_hmac_secret", otpSecret+"\n", 0o444)
	writeModeFile(t, secretsDir, "payment_webhook_secret", paySecret+"\r\n", 0o444)
	writeModeFile(t, secretsDir, "internal_secret_gateway", gwSecret+"\n", 0o444)
	writeModeFile(t, secretsDir, "internal_secret_inventory", invSecret+"\r\n", 0o444)
	writeModeFile(t, secretsDir, "internal_secret_checkout", coSecret+"\n", 0o444)
	catSecretFile := writeModeFile(t, secretsDir, "internal_secret_catalog", catSecret+"\n", 0o444)

	keyAPrivSrc, keyAPubSrc, _ := WriteTestKeyPEM(t, s.dir, "key-a")
	keyBPrivSrc, keyBPubSrc, _ := WriteTestKeyPEM(t, s.dir, "key-b")
	keyAPrivPEM := readFile(t, keyAPrivSrc)
	keyBPrivPEM := readFile(t, keyBPrivSrc)
	writeModeFile(t, secretsDir, "jwt_key_a.pem", keyAPrivPEM+"\n", 0o444)
	writeModeFile(t, secretsDir, "jwt_key_a.pub.pem", readFile(t, keyAPubSrc)+"\n", 0o444)
	writeModeFile(t, secretsDir, "jwt_key_b.pem", keyBPrivPEM+"\n", 0o444)
	writeModeFile(t, secretsDir, "jwt_key_b.pub.pem", readFile(t, keyBPubSrc)+"\n", 0o444)

	t.Run("operator commands accept *_FILE", func(t *testing.T) {
		runWithEnv := func(bin string, env []string, args ...string) {
			t.Helper()
			cmd := exec.CommandContext(t.Context(), s.dir+"/"+bin, args...)
			cmd.Dir = "../.."
			cmd.Env = env
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s %v failed: %v\n%s", bin, args, err, out)
			}
		}
		dbOnly := []string{"DATABASE_URL_FILE=" + dbFile}
		runWithEnv("migrate", dbOnly)
		runWithEnv("seed", dbOnly, "-stores", "4", "-units", "400")
		runWithEnv("update-product", dbOnly, "-product", "product-01", "-description", "updated via secret file")
		runWithEnv("catalog", dbOnly, "dlq", "list", "-source", "consumer")
	})

	t.Run("full purchase and key rotation with file-only secrets as non-root user", func(t *testing.T) {
		catAddr := freeAddr(t)
		invAddr := freeAddr(t)
		coAddr := freeAddr(t)
		gwAddr := freeAddr(t)
		catURL := "http://" + catAddr
		invURL := "http://" + invAddr
		coURL := "http://" + coAddr
		gwURL := "http://" + gwAddr
		jwksURL := gwURL + "/.well-known/jwks.json"
		const otpCode = "592418"

		// Each service receives only the secrets it needs, all via *_FILE in /run/secrets.
		catalog := startNonRootService(t, s.prefix+"-sec-catalog", nonRootUser, staticBins, secretsDir, "catalog", catAddr,
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"REDIS_URL_FILE=/run/secrets/redis_url",
			"RABBITMQ_URL_FILE=/run/secrets/rabbitmq_url",
			"INTERNAL_SECRET_GATEWAY_FILE=/run/secrets/internal_secret_gateway",
			"INTERNAL_SECRET_INVENTORY_FILE=/run/secrets/internal_secret_inventory",
		)
		inventory := startNonRootService(t, s.prefix+"-sec-inventory", nonRootUser, staticBins, secretsDir, "inventory", invAddr,
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"REDIS_URL_FILE=/run/secrets/redis_url",
			"RABBITMQ_URL_FILE=/run/secrets/rabbitmq_url",
			"CATALOG_URL="+catURL,
			"JWKS_URL="+jwksURL,
			"JWKS_REFRESH_INTERVAL=1h",
			"JWKS_UNKNOWN_KEY_COOLDOWN=50ms",
			"INTERNAL_SECRET_GATEWAY_FILE=/run/secrets/internal_secret_gateway",
			"INTERNAL_SECRET_INVENTORY_FILE=/run/secrets/internal_secret_inventory",
			"INTERNAL_SECRET_CHECKOUT_FILE=/run/secrets/internal_secret_checkout",
			"INTERNAL_SECRET_CATALOG_FILE=/run/secrets/internal_secret_catalog",
		)
		checkout := startNonRootService(t, s.prefix+"-sec-checkout", nonRootUser, staticBins, secretsDir, "checkout", coAddr,
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"RABBITMQ_URL_FILE=/run/secrets/rabbitmq_url",
			"INVENTORY_URL="+invURL,
			"GATEWAY_URL="+gwURL,
			"JWKS_URL="+jwksURL,
			"JWKS_REFRESH_INTERVAL=1h",
			"JWKS_UNKNOWN_KEY_COOLDOWN=50ms",
			"PAYMENT_WEBHOOK_SECRET_FILE=/run/secrets/payment_webhook_secret",
			"INTERNAL_SECRET_CHECKOUT_FILE=/run/secrets/internal_secret_checkout",
			"MOCK_PAYMENT_PROFILE=success",
		)
		gateway := startNonRootService(t, s.prefix+"-sec-gateway-a", nonRootUser, staticBins, secretsDir, "gateway", gwAddr,
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"REDIS_URL_FILE=/run/secrets/redis_url",
			"CATALOG_URL="+catURL,
			"INVENTORY_URL="+invURL,
			"CHECKOUT_URL="+coURL,
			"OTP_HMAC_SECRET_FILE=/run/secrets/otp_hmac_secret",
			"JWT_SIGNING_KEY_ID=key-a",
			"JWT_SIGNING_KEY_FILE=/run/secrets/jwt_key_a.pem",
			"JWT_EXTRA_PUBLIC_KEYS=key-b=/run/secrets/jwt_key_b.pub.pem",
			"MOCK_OTP_ENABLED=true",
			"MOCK_OTP_CODE="+otpCode,
			"TRUSTED_PROXIES=127.0.0.1",
		)
		notification := startNonRootService(t, s.prefix+"-sec-notification", nonRootUser, staticBins, secretsDir, "notification", "",
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"RABBITMQ_URL_FILE=/run/secrets/rabbitmq_url",
		)

		// Snapshot recovery also uses INTERNAL_SECRET_<CALLER>_FILE.
		recoverCmd := exec.CommandContext(t.Context(), s.dir+"/catalog", "projection", "recover")
		recoverCmd.Dir = "../.."
		recoverCmd.Env = []string{
			"DATABASE_URL_FILE=" + dbFile,
			"RABBITMQ_URL_FILE=" + rmqFile,
			"INVENTORY_URL=" + invURL,
			"INTERNAL_SECRET_CATALOG_FILE=" + catSecretFile,
		}
		if out, err := recoverCmd.CombinedOutput(); err != nil {
			t.Fatalf("catalog projection recover with *_FILE: %v\n%s", err, out)
		}

		// Sign in via OTP (proves OTP_HMAC_SECRET_FILE + JWT_SIGNING_KEY_FILE).
		signIn := func(phone, ip string) (string, string) {
			t.Helper()
			post := func(path, body string) (*http.Response, []byte) {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gwURL+path, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Forwarded-For", ip)
				resp, err := checkoutClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				raw, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("%s: HTTP %d: %s (%v)", path, resp.StatusCode, raw, err)
				}
				return resp, raw
			}
			var ch otpChallengeResp
			_, raw := post("/api/auth/otp/request", fmt.Sprintf(`{"phone":%q}`, phone))
			if err := json.Unmarshal(raw, &ch); err != nil {
				t.Fatal(err)
			}
			var sess otpVerifyResp
			resp, raw := post("/api/auth/otp/verify", fmt.Sprintf(`{"challenge_id":%q,"otp":%q}`, ch.ChallengeID, otpCode))
			if err := json.Unmarshal(raw, &sess); err != nil {
				t.Fatal(err)
			}
			return sess.AccessToken, findCookie(resp, refreshCookie).Value
		}

		const phoneA = "+919823456789"
		tokenA, cookieA := signIn(phoneA, "203.0.113.11")

		// Browse until Catalog projects stock, then reserve and complete checkout.
		var localities struct {
			Locations []struct{ Latitude, Longitude float64 }
		}
		status, body := getDiscovery(t, gwURL, "/api/locations")
		if err := json.Unmarshal(body, &localities); status != 200 || err != nil {
			t.Fatalf("localities: HTTP %d: %s", status, body)
		}
		var product listedProduct
		var lat, lng float64
		Eventually(t, 20*time.Second, func() bool {
			for _, at := range localities.Locations {
				lat, lng = at.Latitude, at.Longitude
				status, body := getDiscovery(t, gwURL, fmt.Sprintf("/api/products?lat=%v&lng=%v&in_stock=true", lat, lng))
				var page storeProducts
				if status == 200 && json.Unmarshal(body, &page) == nil && len(page.Products) > 0 {
					product = page.Products[0]
					return true
				}
			}
			return false
		})

		reserveBody := fmt.Sprintf(`{"product_id":%q,"qty":1,"latitude":%v,"longitude":%v}`, product.ID, lat, lng)
		var held ReserveResult
		Eventually(t, 15*time.Second, func() bool {
			var err error
			held, err = TryReserve(t.Context(), gwURL, tokenA, "sec-file-res", reserveBody)
			return err == nil && held.Status == 200
		})
		order := Checkout(t, gwURL, tokenA, "sec-file-pay", checkoutBody(held.ReservationID), 200, "")
		Eventually(t, 15*time.Second, func() bool {
			got, err := TryGetOrder(t.Context(), gwURL, tokenA, order.ID)
			return err == nil && got.Status == 200 && got.OrderStatus == "CONFIRMED" && got.PaymentStatus == "SUCCEEDED"
		})
		pool := testPool(t, s)
		expectText(t, deliveredMessage(t, pool, order.ID, "OrderConfirmed"), order.ID)
		if sent := mockDeliveriesForOrder(t, pool, order.ID); len(sent) != 1 {
			t.Fatalf("want one notification, got %+v", sent)
		}
		CheckStock(t, pool, product.StoreID, product.ID, 5)

		// Restock, projection rebuild and snapshot recovery all accept *_FILE.
		for _, tc := range []struct {
			bin  string
			env  []string
			args []string
		}{
			{
				bin:  "restock",
				env:  []string{"DATABASE_URL_FILE=" + dbFile},
				args: []string{"-store", "store-001", "-product", "product-01", "-qty", "1"},
			},
			{
				bin:  "catalog",
				env:  []string{"DATABASE_URL_FILE=" + dbFile, "RABBITMQ_URL_FILE=" + rmqFile},
				args: []string{"projection", "rebuild"},
			},
		} {
			cmd := exec.CommandContext(t.Context(), s.dir+"/"+tc.bin, tc.args...)
			cmd.Dir = "../.."
			cmd.Env = tc.env
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s %v with *_FILE: %v\n%s", tc.bin, tc.args, err, out)
			}
		}

		// Rotate active signing key from key-a to key-b while keeping key-a in
		// JWT_EXTRA_PUBLIC_KEYS. Both old (key-a) and new (key-b) tokens verify.
		gatewayALogs := gateway.logs(t)
		gateway.remove()
		gatewayB := startNonRootService(t, s.prefix+"-sec-gateway-b", nonRootUser, staticBins, secretsDir, "gateway", gwAddr,
			"DATABASE_URL_FILE=/run/secrets/database_url",
			"REDIS_URL_FILE=/run/secrets/redis_url",
			"CATALOG_URL="+catURL,
			"INVENTORY_URL="+invURL,
			"CHECKOUT_URL="+coURL,
			"OTP_HMAC_SECRET_FILE=/run/secrets/otp_hmac_secret",
			"JWT_SIGNING_KEY_ID=key-b",
			"JWT_SIGNING_KEY_FILE=/run/secrets/jwt_key_b.pem",
			"JWT_EXTRA_PUBLIC_KEYS=key-a=/run/secrets/jwt_key_a.pub.pem",
			"MOCK_OTP_ENABLED=true",
			"MOCK_OTP_CODE="+otpCode,
			"TRUSTED_PROXIES=127.0.0.1",
		)
		const phoneB = "+919823456790"
		tokenB, cookieB := signIn(phoneB, "203.0.113.12")
		if got, err := TryGetOrder(t.Context(), gwURL, tokenA, order.ID); err != nil || got.Status != 200 {
			t.Fatalf("key-a token failed during rotation overlap: status=%d err=%v", got.Status, err)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gwURL+"/api/cart", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tokenB)
		resp, err := checkoutClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("key-b token on /api/cart: HTTP %d, want 200", resp.StatusCode)
		}

		// Verify no container log leaked any credential, token, cookie or phone.
		allLogs := map[string][]byte{
			"catalog":      catalog.logs(t),
			"inventory":    inventory.logs(t),
			"checkout":     checkout.logs(t),
			"gateway-a":    gatewayALogs,
			"gateway-b":    gatewayB.logs(t),
			"notification": notification.logs(t),
		}
		forbidden := []string{
			s.DatabaseURL, s.RabbitMQURL, otpSecret, paySecret,
			gwSecret, invSecret, coSecret, catSecret,
			tokenA, cookieA, phoneA[1:], tokenB, cookieB, phoneB[1:],
			otpCode, "PRIVATE KEY",
		}
		for svc, logBytes := range allLogs {
			for i, secret := range forbidden {
				if bytes.Contains(logBytes, []byte(secret)) {
					t.Errorf("%s log leaked forbidden value #%d", svc, i)
				}
			}
		}
	})

	t.Run("non-root container refuses unreadable secret file without leaking contents", func(t *testing.T) {
		unreadableDir := t.TempDir()
		if err := os.Chmod(unreadableDir, 0o755); err != nil {
			t.Fatal(err)
		}
		const secretSentinel = "postgres://blinkut:unreadable_secret_99@127.0.0.1:5432/db"
		writeModeFile(t, unreadableDir, "database_url", secretSentinel+"\n", 0o400)
		writeModeFile(t, unreadableDir, "rabbitmq_url", s.RabbitMQURL+"\n", 0o444)

		cname := s.prefix + "-sec-unreadable"
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = exec.CommandContext(ctx, "docker", "rm", "-fv", cname).Run()
		})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", "run",
			"--name", cname,
			"--user", nonRootUser,
			"-v", staticBins+":/usr/local/bin/blinkut:ro",
			"-v", unreadableDir+":/run/secrets:ro",
			"--entrypoint", "/usr/local/bin/blinkut/notification",
			"-e", "DATABASE_URL_FILE=/run/secrets/database_url",
			"-e", "RABBITMQ_URL_FILE=/run/secrets/rabbitmq_url",
			"redis:8-alpine",
		)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-root container to fail on 0400 secret file; output: %s", out)
		}
		msg := string(out)
		if !strings.Contains(msg, "DATABASE_URL_FILE") {
			t.Fatalf("output should name DATABASE_URL_FILE: %s", msg)
		}
		if strings.Contains(msg, secretSentinel) {
			t.Fatalf("output leaked secret contents: %s", msg)
		}
	})

	t.Run("startup refuses conflicting, missing or empty secret files without leaking", func(t *testing.T) {
		badDir := t.TempDir()
		emptyFile := writeModeFile(t, badDir, "empty", "\n", 0o600)

		cases := []struct {
			name      string
			bin       string
			env       []string
			wantNamed string
			forbidden []string
		}{
			{
				name: "migrate conflicting DATABASE_URL",
				bin:  "migrate",
				env: []string{
					"DATABASE_URL=" + s.DatabaseURL,
					"DATABASE_URL_FILE=" + dbFile,
				},
				wantNamed: "DATABASE_URL_FILE",
				forbidden: []string{s.DatabaseURL},
			},
			{
				name: "seed empty DATABASE_URL_FILE",
				bin:  "seed",
				env: []string{
					"DATABASE_URL_FILE=" + emptyFile,
				},
				wantNamed: "DATABASE_URL_FILE",
			},
			{
				name: "inventory missing INTERNAL_SECRET_CHECKOUT_FILE",
				bin:  "inventory",
				env: []string{
					"HTTP_ADDR=127.0.0.1:0",
					"DATABASE_URL_FILE=" + dbFile,
					"REDIS_URL_FILE=" + filepath.Join(secretsDir, "redis_url"),
					"RABBITMQ_URL_FILE=" + rmqFile,
					"INTERNAL_SECRET_GATEWAY_FILE=" + filepath.Join(secretsDir, "internal_secret_gateway"),
					"INTERNAL_SECRET_INVENTORY_FILE=" + filepath.Join(secretsDir, "internal_secret_inventory"),
					"INTERNAL_SECRET_CATALOG_FILE=" + catSecretFile,
					"INTERNAL_SECRET_CHECKOUT_FILE=" + filepath.Join(badDir, "does-not-exist"),
				},
				wantNamed: "INTERNAL_SECRET_CHECKOUT_FILE",
			},
			{
				name: "checkout empty PAYMENT_WEBHOOK_SECRET_FILE",
				bin:  "checkout",
				env: []string{
					"HTTP_ADDR=127.0.0.1:0",
					"DATABASE_URL_FILE=" + dbFile,
					"RABBITMQ_URL_FILE=" + rmqFile,
					"INTERNAL_SECRET_CHECKOUT_FILE=" + filepath.Join(secretsDir, "internal_secret_checkout"),
					"PAYMENT_WEBHOOK_SECRET_FILE=" + emptyFile,
				},
				wantNamed: "PAYMENT_WEBHOOK_SECRET_FILE",
			},
			{
				name: "gateway conflicting OTP_HMAC_SECRET",
				bin:  "gateway",
				env: []string{
					"HTTP_ADDR=127.0.0.1:0",
					"DATABASE_URL_FILE=" + dbFile,
					"REDIS_URL_FILE=" + filepath.Join(secretsDir, "redis_url"),
					"JWT_SIGNING_KEY_FILE=" + filepath.Join(secretsDir, "jwt_key_a.pem"),
					"OTP_HMAC_SECRET=" + otpSecret,
					"OTP_HMAC_SECRET_FILE=" + filepath.Join(secretsDir, "otp_hmac_secret"),
				},
				wantNamed: "OTP_HMAC_SECRET_FILE",
				forbidden: []string{otpSecret},
			},
			{
				name: "gateway conflicting JWT_SIGNING_KEY_FILE and PEM",
				bin:  "gateway",
				env: []string{
					"HTTP_ADDR=127.0.0.1:0",
					"DATABASE_URL_FILE=" + dbFile,
					"REDIS_URL_FILE=" + filepath.Join(secretsDir, "redis_url"),
					"JWT_SIGNING_KEY_FILE=" + filepath.Join(secretsDir, "jwt_key_a.pem"),
					"JWT_SIGNING_KEY_PEM=" + keyAPrivPEM,
					"OTP_HMAC_SECRET_FILE=" + filepath.Join(secretsDir, "otp_hmac_secret"),
				},
				wantNamed: "JWT_SIGNING_KEY_FILE",
				forbidden: []string{"PRIVATE KEY", keyAPrivPEM},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, s.dir+"/"+tc.bin)
				cmd.Dir = "../.."
				cmd.Env = tc.env
				out, err := cmd.CombinedOutput()
				if err == nil {
					t.Fatalf("%s unexpectedly succeeded; output: %s", tc.bin, out)
				}
				msg := string(out)
				if !strings.Contains(msg, tc.wantNamed) {
					t.Fatalf("expected %s in output, got: %s", tc.wantNamed, msg)
				}
				for _, f := range tc.forbidden {
					if strings.Contains(msg, f) {
						t.Fatalf("output leaked secret material: %s", msg)
					}
				}
			})
		}
	})
}
