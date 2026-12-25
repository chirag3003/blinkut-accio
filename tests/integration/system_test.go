package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSystem(t *testing.T) {
	t.Parallel()
	s := NewStack(t)
	t.Run("all migrations can be repeated", func(t *testing.T) {
		output := s.Migrate(t)
		for _, schema := range []string{"auth", "catalog", "checkout", "inventory", "notification"} {
			if !strings.Contains(output, schema+": 0 applied") {
				t.Fatalf("expected %s to be up to date: %s", schema, output)
			}
		}
	})
	s.Start(t, "inventory")
	s.Start(t, "checkout")
	s.Start(t, "notification")
	catalog := s.Start(t, "catalog")
	gateway := s.Start(t, "gateway", "CATALOG_URL="+catalog.URL)
	t.Run("correlation across gateway and catalog", func(t *testing.T) {
		for _, supplied := range []string{"test-correlation", ""} {
			req, err := http.NewRequestWithContext(t.Context(), "GET", gateway.URL+"/healthz/catalog", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Correlation-ID", supplied)
			const traceID = "0123456789abcdef0123456789abcdef"
			req.Header.Set("traceparent", "00-"+traceID+"-0123456789abcdef-01")
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || string(body) != "ok" {
				t.Fatalf("catalog health: %s %q %v", resp.Status, body, err)
			}
			id := resp.Header.Get("X-Correlation-ID")
			if id == "" || (supplied != "" && id != supplied) {
				t.Fatalf("correlation ID: %q (supplied %q)", id, supplied)
			}
			for _, p := range []*Process{gateway, catalog} {
				log := p.Logs(t)
				if !bytes.Contains(log, []byte(`"correlation_id":"`+id+`"`)) ||
					!bytes.Contains(log, []byte(`"trace_id":"`+traceID+`"`)) {
					t.Fatalf("missing correlation or trace in %s log", p.name)
				}
			}
		}
	})
	t.Run("drain exports traces and metrics", func(t *testing.T) {
		var mu sync.Mutex
		payload := map[string][]byte{}
		collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			payload[r.URL.Path] = append(payload[r.URL.Path], data...)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/x-protobuf")
		}))
		t.Cleanup(collector.Close)
		export := "OTEL_EXPORTER_OTLP_ENDPOINT=" + collector.URL
		c := s.Start(t, "catalog", export)
		g := s.Start(t, "gateway", export, "CATALOG_URL="+c.URL)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(g.URL + "/healthz/catalog")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatal(resp.Status)
		}
		g.Stop(t)
		c.Stop(t)
		mu.Lock()
		defer mu.Unlock()
		for _, path := range []string{"/v1/traces", "/v1/metrics"} {
			for _, name := range []string{"gateway", "catalog"} {
				if !bytes.Contains(payload[path], []byte(name)) {
					t.Errorf("missing %s export for %s", path, name)
				}
			}
		}
		if !bytes.Contains(payload["/v1/traces"], []byte("GET /healthz/catalog")) ||
			!bytes.Contains(payload["/v1/metrics"], []byte("http.server.request.duration")) {
			t.Error("expected HTTP span and request duration metric")
		}
	})
	t.Run("catalog crash and restart", func(t *testing.T) {
		check := func(want int) {
			t.Helper()
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(gateway.URL + "/healthz/catalog")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != want {
				t.Fatalf("want %d, got %s", want, resp.Status)
			}
		}
		catalog.Kill(t)
		check(503)
		catalog.Restart(t)
		check(200)
	})
	t.Run("replica can connect after dependency crashes", func(t *testing.T) {
		for _, dep := range []string{"postgres", "redis", "rabbitmq"} {
			s.KillDependency(t, dep)
			s.RestartDependency(t, dep)
		}
		s.Start(t, "inventory")
	})
}
