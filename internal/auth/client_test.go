package auth_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestInternalClient(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	leaked := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked = true }))
	defer elsewhere.Close()
	var got http.Header
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
	}))
	defer service.Close()

	ctx := telemetry.WithCorrelationID(t.Context(), "corr-1")
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	}))
	client := auth.NewInternalClient("checkout", "secret-1", time.Second)
	defer client.Close()
	resp, err := client.Do(ctx, http.MethodPost, service.URL, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || leaked {
		t.Fatalf("status %d; the redirect was followed with the secret: %v", resp.StatusCode, leaked)
	}
	for name, want := range map[string]string{
		auth.HeaderServiceName: "checkout", auth.HeaderInternalSecret: "secret-1",
		telemetry.CorrelationHeader: "corr-1", "Content-Type": "application/json",
		"Traceparent": "00-01000000000000000000000000000000-0200000000000000-01",
	} {
		if got.Get(name) != want {
			t.Errorf("%s: %q, want %q", name, got.Get(name), want)
		}
	}
}
