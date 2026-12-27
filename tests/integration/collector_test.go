package integration

import (
	"strings"
	"testing"
	"time"

	colmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	metrics "go.opentelemetry.io/proto/otlp/metrics/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

// The services redact at their source. These are what one of them would leak if
// it missed, and what infrastructure logs could carry.
func TestCollectorRedactsBeforeExport(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	collector := NewCollector(t, destination)

	jwt := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"
	signature := "v1=" + strings.Repeat("ab", 32)
	secrets := []string{jwt, "opaque-credential", "480275", "9812345678", "pay_7f", signature}
	leaks := []string{
		"bad token " + jwt, "Authorization: Bearer opaque-credential", `cannot decode {"otp":"480275"}`,
		"dial postgres://app:opaque-credential@db:5432/x", "password=opaque-credential", "no account for +919812345678",
		`cannot parse {"payment_id":"pay_7f","amount":4999}`, "t=1700000000," + signature,
		"-----BEGIN PRIVATE KEY-----\nopaque-credential\n-----END PRIVATE KEY-----",
	}
	keys := []*common.KeyValue{text("authorization", "opaque-credential"), text("http.request.header.cookie", "opaque-credential"),
		text("otp", "480275"), text("phone", "9812345678"), text("refresh_token", "opaque-credential"), text("order_id", "order-1")}
	for i, leak := range leaks {
		keys = append(keys, text("detail."+string(rune('a'+i)), leak))
	}

	now := uint64(time.Now().UnixNano())
	collector.Send(t, "/v1/traces", &coltrace.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource: &resource.Resource{Attributes: append([]*common.KeyValue{text("service.name", "gateway")}, keys...)},
		ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{{
			TraceId: []byte("0123456789abcdef"), SpanId: []byte("01234567"), Name: "leaky " + jwt,
			StartTimeUnixNano: now, EndTimeUnixNano: now + 1, Attributes: keys,
			Events: []*trace.Span_Event{{Name: "exception", Attributes: keys}},
			Status: &trace.Status{Code: trace.Status_STATUS_CODE_ERROR, Message: strings.Join(leaks, " ")},
		}}}},
	}}})
	collector.Send(t, "/v1/metrics", gauge("leaky.metric", keys...))
	fields := map[string]any{"authorization": "opaque-credential", "otp": "480275", "nested": map[string]any{"refresh_token": "opaque-credential", "note": jwt}}
	for i, leak := range leaks {
		fields["detail_"+string(rune('a'+i))] = leak
	}
	lines := []any{record("gateway", "ERROR", "failed with "+jwt+" for +919812345678", fields)}
	for _, leak := range leaks {
		lines = append(lines, leak) // A line that is not JSON, as infrastructure writes.
	}
	lines = append(lines, record("gateway", "WARN", "sentinel", map[string]any{"order_id": "order-1"}))
	collector.Write(t, appContainer, nil, lines...)

	received(t, destination, "sentinel")
	Eventually(t, 30*time.Second, func() bool {
		return len(destination.Spans()) == 1 && len(destination.Points("leaky.metric")) == 1
	})
	collector.Stop(t)

	exported := destination.Texts()
	for _, s := range destination.Spans() {
		exported = append(exported, s.Name)
	}
	all := strings.Join(exported, "\n")
	for _, secret := range secrets {
		for _, line := range exported {
			if strings.Contains(line, secret) {
				t.Errorf("%q was exported: %s", secret, line)
				break
			}
		}
	}
	if !strings.Contains(all, "order_id: order-1") {
		t.Errorf("an ordinary ID was not kept:\n%s", all)
	}
}

func TestCollectorReportsItsOwnHealth(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	destination.Refuse("/v1/traces")
	collector := NewCollector(t, destination)

	// Metrics are never sampled.
	const series = 500
	for i := range series {
		collector.Send(t, "/v1/metrics", gauge("test.metric", number("series", i)))
	}
	now := uint64(time.Now().UnixNano())
	collector.Send(t, "/v1/traces", spansOf("gateway", &trace.Span{
		TraceId: []byte("0123456789abcdef"), SpanId: []byte("01234567"), Name: "lost",
		StartTimeUnixNano: now, EndTimeUnixNano: now + 1, Status: &trace.Status{Code: trace.Status_STATUS_CODE_ERROR},
	}))
	Eventually(t, 30*time.Second, func() bool {
		return len(destination.Points("test.metric")) == series &&
			destination.Total("otel-collector", "otelcol_exporter_send_failed_spans", nil) == 1
	})
	for _, metric := range []string{"otelcol_exporter_queue_size", "otelcol_exporter_queue_capacity",
		"otelcol_receiver_accepted_metric_points", "otelcol_receiver_refused_metric_points", "otelcol_exporter_sent_metric_points"} {
		Eventually(t, 10*time.Second, func() bool { return len(destination.Points(metric)) > 0 })
	}
	for _, p := range destination.Points("otelcol_exporter_queue_capacity") {
		if p.Value <= 0 {
			t.Errorf("unbounded queue: %+v", p)
		}
	}
}

// A destination that hangs must not hold up a stop.
func TestCollectorStopsWithinItsBound(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	destination.Stall()
	collector := NewCollector(t, destination)
	collector.Send(t, "/v1/metrics", gauge("test.metric"))
	collector.Write(t, appContainer, nil, record("gateway", "WARN", "stalled", nil))

	start := time.Now()
	collector.Stop(t)
	if took := time.Since(start); took > 20*time.Second {
		t.Errorf("stopping took %s", took)
	}
}

// An unavailable infrastructure receiver must not block the host, Collector,
// OTLP or log pipelines.
func TestCollectorUnavailableReceiverDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	// NewCollector points PostgreSQL, Redis and RabbitMQ at refused ports.
	collector := NewCollector(t, destination)

	collector.Send(t, "/v1/metrics", gauge("alive.metric"))
	collector.Write(t, appContainer, nil, record("gateway", "WARN", "still flowing", nil))

	received(t, destination, "still flowing")
	for _, metric := range []string{
		"alive.metric",
		"system.cpu.time",
		"system.cpu.utilization",
		"system.memory.usage",
		"system.memory.utilization",
		"system.filesystem.usage",
		"system.filesystem.utilization",
		"system.disk.io",
		"system.network.io",
		"otelcol_exporter_sent_metric_points",
	} {
		t.Run(metric, func(t *testing.T) {
			Eventually(t, 15*time.Second, func() bool { return len(destination.Points(metric)) > 0 })
		})
	}
}

func gauge(name string, attributes ...*common.KeyValue) *colmetrics.ExportMetricsServiceRequest {
	return &colmetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metrics.ResourceMetrics{{
		Resource: &resource.Resource{Attributes: []*common.KeyValue{text("service.name", "inventory")}},
		ScopeMetrics: []*metrics.ScopeMetrics{{Metrics: []*metrics.Metric{{Name: name, Data: &metrics.Metric_Gauge{
			Gauge: &metrics.Gauge{DataPoints: []*metrics.NumberDataPoint{{
				TimeUnixNano: uint64(time.Now().UnixNano()), Attributes: attributes, Value: &metrics.NumberDataPoint_AsInt{AsInt: 1},
			}}},
		}}}}},
	}}}
}
