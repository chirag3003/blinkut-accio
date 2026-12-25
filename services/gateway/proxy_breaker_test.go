package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/resilience"

	"github.com/gofiber/fiber/v3"
)

// A deliberate 503 passes through and never opens the circuit; any other does.
func TestProxyCircuitCountsOnlyRealFailures(t *testing.T) {
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/waiting-room":
			w.WriteHeader(503)
			io.WriteString(w, `{"code":"WAITING_ROOM_UNAVAILABLE"}`)
		case "/feature-off":
			w.Header().Set(resilience.FeatureOffHeader, "true")
			w.WriteHeader(503)
			io.WriteString(w, `{"code":"SERVICE_UNAVAILABLE"}`)
		case "/broken":
			w.WriteHeader(503)
			io.WriteString(w, `{"code":"SERVICE_UNAVAILABLE"}`)
		}
	}))
	defer downstream.Close()
	p, err := newProxy(downstream.URL, config.Config{ProxyTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := resilience.NewBreaker(resilience.GatewayReservations)
	if err != nil {
		t.Fatal(err)
	}
	p = p.via(breaker)
	app := fiber.New()
	for _, path := range []string{"/waiting-room", "/feature-off", "/broken", "/healthy"} {
		app.Get(path, p.forward(path))
	}
	get := func(path string) (int, http.Header) {
		t.Helper()
		resp, err := app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode, resp.Header
	}
	for range 30 {
		for _, path := range []string{"/waiting-room", "/feature-off"} {
			if status, header := get(path); status != 503 || header.Get(resilience.FeatureOffHeader) != "" {
				t.Fatalf("%s: %d %v", path, status, header)
			}
		}
	}
	if status, _ := get("/healthy"); status != 200 {
		t.Fatalf("deliberate 503s opened the circuit: %d", status)
	}
	for range 10 {
		get("/broken")
	}
	if status, _ := get("/healthy"); status != 503 {
		t.Fatalf("real failures did not open the circuit: %d", status)
	}
}
