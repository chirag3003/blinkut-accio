package integration

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

const webhookSecret = "test-only-secret-for-signed-callbacks"

func signature(body, secret string, at time.Time) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", at.Unix(), body)
	return fmt.Sprintf("t=%d,v1=%x", at.Unix(), mac.Sum(nil))
}

func postWebhook(t *testing.T, base, body, media, sig string, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/api/payments/webhook", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", media)
	req.Header.Set("X-Signature", sig)
	resp, err := checkoutClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("webhook: got %d, want %d", resp.StatusCode, want)
	}
}

func TestWebhookProtection(t *testing.T) {
	s := NewStack(t)
	co := s.Start(t, "checkout", "PAYMENT_WEBHOOK_SECRET="+webhookSecret)
	gw := s.Start(t, "gateway", "CHECKOUT_URL="+co.URL)
	const body = `{
	  "event_id":"evt_123", "event_type":"payment.succeeded", "payment_id":"pay_456",
	  "payment_attempt_id":"attempt_789","order_id":"ord_101",
	  "amount":9000, "currency":"INR", "occurred_at":"2020-01-01T00:00:00Z"
	}`
	const media = "application/json"
	now := time.Now()
	valid := signature(body, webhookSecret, now)
	s.KillDependency(t, "redis")
	postWebhook(t, gw.URL, strings.Repeat("x", 16385), media, valid, 413)
	postWebhook(t, gw.URL, body, "text/plain", valid, 415)
	for _, base := range []string{gw.URL, co.URL} {
		for _, bad := range []string{"", valid+"a", valid+",v1=0", signature(body, "wrong", now),
			signature(body, webhookSecret, now.Add(-6*time.Minute)), signature(body, webhookSecret, now.Add(6*time.Minute))} {
			postWebhook(t, base, body, media, bad, 401)
		}
		postWebhook(t, base, body+" ", media, valid, 401)
		postWebhook(t, base, "{", media, valid, 401)
	}
	for _, bad := range []string{"{", "{}", strings.Replace(body, "payment.succeeded", "unknown", 1),
		strings.Replace(body, `"amount":9000,`, "", 1), strings.Replace(body, "9000", "-1", 1)} {
		postWebhook(t, gw.URL, bad, media, signature(bad, webhookSecret, now), 400)
	}
	postWebhook(t, gw.URL, body, media+"; charset=utf-8", valid, 200)
	postWebhook(t, gw.URL, body, media, valid, 200)
	if bytes.Contains(co.Logs(t), []byte(webhookSecret)) || bytes.Contains(gw.Logs(t), []byte(webhookSecret)) {
		t.Fatal("webhook secret logged")
	}
	s.KillDependency(t, "postgres")
	postWebhook(t, gw.URL, body, media, valid, 503)
}
