package integration

import (
	"math/rand/v2"
	"testing"
	"time"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

// traceClass is one kind of request, of which count traces are sent.
type traceClass struct {
	name, service, route, outcome string
	status                        int
	took                          time.Duration
	count, least, most            int // Kept traces expected.
}

func TestCollectorSamplesTraces(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	collector := NewCollector(t, destination)

	quick := 20 * time.Millisecond
	// The ranges are wide around the rate, and the seeded trace IDs make each
	// run keep the same traces.
	classes := []traceClass{
		{"server error", "inventory", "/api/cart/reserve", "SERVER_ERROR", 500, quick, 200, 200, 200},
		{"slow", "catalog", "/api/products", "OK", 200, 1100 * time.Millisecond, 200, 200, 200},
		{"slow refusal", "inventory", "/api/cart/reserve", "INSUFFICIENT_STOCK", 409, 1100 * time.Millisecond, 100, 100, 100},
		{"slow health check", "gateway", "/healthz", "OK", 200, 1100 * time.Millisecond, 50, 50, 50},
		{"failed health check", "gateway", "/readyz", "SERVICE_UNAVAILABLE", 503, quick, 50, 50, 50},
		{"health check", "gateway", "/healthz", "OK", 200, quick, 500, 0, 0},
		{"proxied health check", "catalog", "/healthz/catalog", "OK", 200, quick, 500, 0, 0},
		{"checkout", "checkout", "/api/checkout", "OK", 201, quick, 2000, 150, 260},
		{"ordinary", "catalog", "/api/products", "OK", 200, quick, 2000, 65, 140},
		{"ordinary conflict", "inventory", "/api/cart/reserve", "PRICE_CHANGED", 409, quick, 2000, 65, 140},
		{"sold out", "inventory", "/api/cart/reserve", "INSUFFICIENT_STOCK", 409, quick, 2000, 5, 40},
		{"waiting room", "inventory", "/api/cart/reserve", "WAITING_ROOM", 429, quick, 2000, 5, 40},
		{"rate limited", "gateway", "/api/checkout", "RATE_LIMIT_EXCEEDED", 429, quick, 2000, 5, 40},
		{"shed", "gateway", "/api/checkout", "SERVICE_OVERLOADED", 429, quick, 2000, 5, 40},
	}
	random := rand.NewChaCha8([32]byte{42})
	for _, class := range classes {
		sendTraces(t, collector, random, class, class.count)
	}
	// Decisions are made in order of arrival, so this one comes after the rest.
	sentinel := traceClass{name: "sentinel", service: "gateway", route: "/", outcome: "SERVER_ERROR", status: 500, took: quick}
	sendTraces(t, collector, random, sentinel, 1)
	kept := func() map[string]int {
		traces := map[string]map[string]bool{}
		for _, span := range destination.Spans() {
			name := span.Attributes["test.class"]
			if traces[name] == nil {
				traces[name] = map[string]bool{}
			}
			traces[name][span.TraceID] = true
		}
		counts := map[string]int{}
		for name, ids := range traces {
			counts[name] = len(ids)
		}
		return counts
	}
	Eventually(t, 30*time.Second, func() bool { return kept()["sentinel"] == 1 })
	collector.Stop(t) // Flushes what was sampled and not yet sent.

	counts := kept()
	for _, class := range classes {
		if got := counts[class.name]; got < class.least || got > class.most {
			t.Errorf("%s: kept %d of %d traces, want %d to %d", class.name, got, class.count, class.least, class.most)
		}
	}
}

// sendTraces sends count one-span traces of a class, as the HTTP middleware of
// the services describes a request.
func sendTraces(t *testing.T, c *Collector, random *rand.ChaCha8, class traceClass, count int) {
	t.Helper()
	const batch = 500
	for sent := 0; sent < count; sent += batch {
		var spans []*trace.Span
		for range min(batch, count-sent) {
			id := make([]byte, 24)
			random.Read(id)
			start := time.Now()
			span := &trace.Span{
				TraceId: id[:16], SpanId: id[16:], Name: class.route, Kind: trace.Span_SPAN_KIND_SERVER,
				StartTimeUnixNano: uint64(start.UnixNano()), EndTimeUnixNano: uint64(start.Add(class.took).UnixNano()),
				Attributes: []*common.KeyValue{text("test.class", class.name), text("http.route", class.route),
					text("outcome", class.outcome), number("http.response.status_code", class.status)},
			}
			if class.status >= 500 {
				span.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}
			}
			spans = append(spans, span)
		}
		c.Send(t, "/v1/traces", spansOf(class.service, spans...))
	}
}

func spansOf(service string, spans ...*trace.Span) *coltrace.ExportTraceServiceRequest {
	return &coltrace.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource:   &resource.Resource{Attributes: []*common.KeyValue{text("service.name", service)}},
		ScopeSpans: []*trace.ScopeSpans{{Spans: spans}},
	}}}
}

func text(key, value string) *common.KeyValue {
	return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: value}}}
}

func number(key string, value int) *common.KeyValue {
	return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: int64(value)}}}
}
