package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

// The real health endpoint can't expose the wire bytes or induce a lost reply.
func TestProxy(t *testing.T) {
	var lost atomic.Bool
	untrusted := []string{"X-User-ID", "X-Customer-ID", "X-Service-Name", "X-Internal-Secret", "X-Forwarded-For", "Forwarded"}
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && !lost.Swap(true) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		for _, name := range untrusted {
			if r.Header.Get(name) != "" {
				t.Errorf("forwarded untrusted %s", name)
			}
		}
		io.Copy(w, r.Body)
	}))
	defer downstream.Close()
	p, err := newProxy(downstream.URL, config.Config{ProxyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	app.Use(telemetry.HTTP())
	app.All("/", p.forward("/"))
	body := []byte(" {\r\n \"a\" :  1,\t\"a\":2 } \n\x00\xff")
	req := httptest.NewRequest("POST", "/", bytes.NewReader(body))
	for _, name := range untrusted {
		req.Header.Set(name, "forged")
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("altered body %q, error %v", got, err)
	}
	resp, err = app.Test(httptest.NewRequest("GET", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("lost response should surface without retry, got %s", resp.Status)
	}
}
