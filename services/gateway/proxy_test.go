package main

import (
	"bytes"
	"io"
	"net"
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

// A service closes connections idle for HTTP_READ_TIMEOUT. Reusing one would
// fail a request that is never retried.
func TestProxyDropsIdleConnectionsFirst(t *testing.T) {
	const idle = 300 * time.Millisecond
	closed := make(chan struct{}, 1)
	downstream := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	downstream.Config.IdleTimeout = idle
	downstream.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	downstream.Start()
	defer downstream.Close()
	p, err := newProxy(downstream.URL, config.Config{ProxyTimeout: time.Second, ReadTimeout: idle})
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	app.Post("/", p.forward("/"))
	for range 2 {
		resp, err := app.Test(httptest.NewRequest("POST", "/", nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("want 200, got %s", resp.Status)
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("idle connection was never closed")
		}
	}
}
