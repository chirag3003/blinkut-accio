package integration

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const appContainer = "0123456789ab"

// record is a log line as the shared logger writes it.
func record(service, severity, message string, fields map[string]any) map[string]any {
	out := map[string]any{"timestamp": time.Now().UTC().Format(time.RFC3339Nano), "severity": severity,
		"message": message, "service": service, "environment": "rehearsal"}
	for key, value := range fields {
		out[key] = value
	}
	return out
}

func request(service, route, method string, status int, outcome string, seconds float64, correlation string) map[string]any {
	return record(service, "INFO", "request", map[string]any{"route": route, "method": method,
		"status": status, "outcome": outcome, "duration": seconds, "correlation_id": correlation})
}

// received waits for the log record with this body, which is written last so
// that everything written before it has been handled.
func received(t *testing.T, destination *Receiver, body string) Log {
	t.Helper()
	var found Log
	Eventually(t, 30*time.Second, func() bool {
		for _, l := range destination.Logs() {
			if l.Body == body {
				found = l
				return true
			}
		}
		return false
	})
	return found
}

func TestCollectorMapsContainerLogs(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	collector := NewCollector(t, destination)

	written := "2026-03-04T05:06:07.123456789Z"
	collector.Write(t, appContainer, nil, map[string]any{
		"timestamp": written, "severity": "ERROR", "message": "request failed", "service": "checkout",
		"environment": "rehearsal", "correlation_id": "support-4711", "order_id": "order-1", "route": "/api/checkout",
		"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
	})
	collector.Write(t, "infra", map[string]string{"com.docker.swarm.service.name": "blinkut_postgres"},
		"2026-03-04 05:06:08.000 UTC [1] LOG:  database system is ready to accept connections")

	// The local mode may read a service's plain output.
	plain := `{"timestamp":"2026-03-04T05:06:09Z","severity":"WARN","message":"plain line","service":"catalog"}` + "\n"
	if err := os.WriteFile(filepath.Join(collector.LogDir, "infra", "local-json.log"), []byte(plain), 0o644); err != nil {
		t.Fatal(err)
	}
	if l := received(t, destination, "plain line"); l.Resource["service.name"] != "catalog" || l.Severity != 13 {
		t.Errorf("plain line: %+v", l)
	}

	got := received(t, destination, "request failed")
	want := Log{Body: "request failed", SeverityText: "ERROR", Severity: 17,
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7"}
	want.Time, _ = time.Parse(time.RFC3339Nano, written)
	if got.SeverityText != want.SeverityText || got.Severity != want.Severity || got.TraceID != want.TraceID ||
		got.SpanID != want.SpanID || !got.Time.Equal(want.Time) {
		t.Errorf("mapped %+v, want %+v", got, want)
	}
	for key, value := range map[string]string{"service.name": "checkout", "deployment.environment.name": "rehearsal"} {
		if got.Resource[key] != value {
			t.Errorf("resource %s = %q, want %q", key, got.Resource[key], value)
		}
	}
	for key, value := range map[string]string{"correlation_id": "support-4711", "order_id": "order-1",
		"route": "/api/checkout", "log.source": "application"} {
		if got.Attributes[key] != value {
			t.Errorf("attribute %s = %q, want %q", key, got.Attributes[key], value)
		}
	}
	for _, key := range []string{"sampling_priority", "sampling_key", "dedup_key"} {
		if _, ok := got.Attributes[key]; ok {
			t.Errorf("working attribute %s was exported", key)
		}
	}

	infra := received(t, destination, "2026-03-04 05:06:08.000 UTC [1] LOG:  database system is ready to accept connections")
	if infra.Attributes["log.source"] != "infrastructure" || infra.Resource["service.name"] != "blinkut_postgres" ||
		infra.Resource["deployment.environment.name"] != "rehearsal" {
		t.Errorf("infrastructure record: %+v", infra)
	}
	if key := destination.Header("signoz-ingestion-key"); key != "test-ingestion-key" {
		t.Errorf("exported with key %q", key)
	}
}

// logClass is one kind of line, of which count are written, each with its own
// correlation ID.
type logClass struct {
	name        string
	line        func(correlation string) map[string]any
	count       int
	least, most int // Kept lines expected.
}

func TestCollectorSamplesLogs(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	collector := NewCollector(t, destination)

	requests := func(service, route, method string, status int, outcome string, seconds float64) func(string) map[string]any {
		return func(correlation string) map[string]any {
			return request(service, route, method, status, outcome, seconds, correlation)
		}
	}
	// Each message is its own, so that no lines are merged as a storm.
	messages := func(severity, message string) func(string) map[string]any {
		return func(correlation string) map[string]any {
			return record("checkout", severity, message, map[string]any{"correlation_id": correlation, "order_id": correlation})
		}
	}
	classes := []logClass{
		{"server error", requests("inventory", "/api/cart/reserve", "POST", 500, "SERVER_ERROR", 0.01), 100, 100, 100},
		{"slow", requests("catalog", "/api/products", "GET", 200, "OK", 1.5), 100, 100, 100},
		{"slow refusal", requests("inventory", "/api/cart/reserve", "POST", 409, "INSUFFICIENT_STOCK", 1.5), 100, 100, 100},
		{"checkout", requests("checkout", "/api/checkout", "POST", 201, "OK", 0.01), 100, 100, 100},
		{"confirmation", requests("inventory", "/internal/reservations/:id/confirm", "POST", 200, "OK", 0.01), 100, 100, 100},
		{"webhook", requests("checkout", "/api/payments/webhook", "POST", 200, "OK", 0.01), 100, 100, 100},
		{"health check", requests("gateway", "/healthz", "GET", 200, "OK", 0.001), 500, 0, 0},
		{"readiness check", requests("catalog", "/readyz", "GET", 200, "OK", 0.001), 500, 0, 0},
		{"ordinary", requests("catalog", "/api/products", "GET", 200, "OK", 0.01), 2000, 65, 140},
		{"order read", requests("checkout", "/api/orders/:id", "GET", 200, "OK", 0.01), 2000, 65, 140},
		{"sold out", requests("inventory", "/api/cart/reserve", "POST", 409, "INSUFFICIENT_STOCK", 0.01), 2000, 5, 40},
		{"waiting room", requests("inventory", "/api/cart/reserve", "POST", 429, "WAITING_ROOM", 0.01), 2000, 5, 40},
		{"rate limited", requests("gateway", "/api/checkout", "POST", 429, "RATE_LIMIT_EXCEEDED", 0.01), 2000, 5, 40},
		{"code requested", messages("INFO", "otp challenge issued"), 2000, 65, 140},
		{"code limited", messages("INFO", "otp request limited"), 2000, 5, 40},
		{"business transition", messages("INFO", "order confirmed"), 100, 100, 100},
		{"recovery", messages("INFO", "interrupted checkout resumed"), 100, 100, 100},
		{"breaker", messages("WARN", "circuit breaker changed state"), 100, 100, 100},
		{"debug", messages("DEBUG", "polled"), 100, 0, 0},
	}
	for _, class := range classes {
		var lines []any
		for i := range class.count {
			line := class.line(class.name + "-" + strconv.Itoa(i))
			line["test_class"] = class.name
			lines = append(lines, line)
		}
		collector.Write(t, appContainer, nil, lines...)
	}
	// The same correlation ID gets the same decision wherever it is logged.
	var pairs []any
	for i := range 2000 {
		for _, service := range []string{"gateway", "catalog"} {
			line := request(service, "/api/products", "GET", 200, "OK", 0.01, fmt.Sprintf("pair-%d", i))
			line["test_class"] = service + " pair"
			pairs = append(pairs, line)
		}
	}
	collector.Write(t, appContainer, nil, pairs...)
	collector.Write(t, appContainer, nil, record("gateway", "INFO", "sentinel", nil))
	received(t, destination, "sentinel")
	collector.Stop(t)

	counts := map[string]int{}
	kept := map[string]map[string]bool{"gateway pair": {}, "catalog pair": {}}
	for _, l := range destination.Logs() {
		class := l.Attributes["test_class"]
		n, _ := strconv.Atoi(l.Attributes["log_count"]) // Set on failures, which may be merged.
		counts[class] += max(n, 1)
		if ids := kept[class]; ids != nil {
			ids[l.Attributes["correlation_id"]] = true
		}
	}
	for _, class := range classes {
		if got := counts[class.name]; got < class.least || got > class.most {
			t.Errorf("%s: kept %d of %d lines, want %d to %d", class.name, got, class.count, class.least, class.most)
		}
	}
	if len(kept["gateway pair"]) == 0 || fmt.Sprint(kept["gateway pair"]) != fmt.Sprint(kept["catalog pair"]) {
		t.Errorf("one correlation ID, different decisions: %v and %v", kept["gateway pair"], kept["catalog pair"])
	}
}

func TestCollectorBoundsErrorStorms(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	collector := NewCollector(t, destination)

	const repeats, orders = 3000, 20
	var lines []any
	for i := range repeats {
		id := strconv.Itoa(i)
		lines = append(lines, record("checkout", "ERROR", "request failed",
			map[string]any{"route": "/api/checkout", "error": "database is down " + id, "correlation_id": id}),
			request("checkout", "/api/checkout", "POST", 503, "SERVICE_UNAVAILABLE", 0.01, id))
	}
	// Failures of different orders are evidence of their own, not repetition.
	for i := range orders {
		lines = append(lines, record("checkout", "ERROR", "checkout saga stuck", map[string]any{"order_id": strconv.Itoa(i)}))
	}
	// So are the changes of a circuit breaker, which carry no ID.
	for _, change := range [][2]string{{"closed", "open"}, {"open", "half-open"}, {"half-open", "closed"}} {
		lines = append(lines, record("gateway", "WARN", "circuit breaker changed state",
			map[string]any{"dependency": "catalog", "from": change[0], "to": change[1]}))
	}
	// Infrastructure repeats itself with a new time and process number in each line.
	for i := range repeats {
		lines = append(lines, fmt.Sprintf("2026-03-04 05:06:%02d.%03d UTC [%d] FATAL:  too many connections", i%60, i%1000, i))
	}
	collector.Write(t, appContainer, nil, lines...)

	totals := func() (records, counted map[string]int) {
		records, counted = map[string]int{}, map[string]int{}
		for _, l := range destination.Logs() {
			n, _ := strconv.Atoi(l.Attributes["log_count"])
			body := l.Body
			if strings.Contains(body, "too many connections") {
				body = "infrastructure"
			}
			records[body]++
			counted[body] += max(n, 1)
		}
		return records, counted
	}
	suppressedTotal := func() float64 {
		var total float64
		for _, p := range destination.Points("blinkut.collector.suppressed_log_records") {
			total += p.Value
		}
		return total
	}
	var records, counted map[string]int
	Eventually(t, 30*time.Second, func() bool {
		records, counted = totals()
		return counted["request failed"] == repeats && counted["request"] == repeats && counted["checkout saga stuck"] == orders &&
			counted["infrastructure"] == repeats && counted["circuit breaker changed state"] == 3 &&
			suppressedTotal() == float64(3*repeats-records["request failed"]-records["request"]-records["infrastructure"])
	})
	// One record per kind of error each second.
	for _, body := range []string{"request failed", "request", "infrastructure"} {
		if records[body] > 10 {
			t.Errorf("%d records of %q for %d repeats", records[body], body, repeats)
		}
	}
	if records["checkout saga stuck"] != orders {
		t.Errorf("kept %d of %d stuck orders", records["checkout saga stuck"], orders)
	}
	if records["circuit breaker changed state"] != 3 {
		t.Errorf("kept %d of 3 breaker changes", records["circuit breaker changed state"])
	}
}

func TestCollectorResumesFromSavedOffsets(t *testing.T) {
	t.Parallel()
	destination := NewReceiver(t)
	// Without a key, as the local mode runs by default.
	collector := NewCollector(t, destination, "SIGNOZ_INGESTION_KEY_FILE=/dev/null")

	line := func(message string) any { return record("gateway", "WARN", message, nil) }
	collector.Write(t, appContainer, nil, line("before 1"), line("before 2"))
	received(t, destination, "before 2")
	collector.Stop(t)
	collector.Write(t, appContainer, nil, line("while down"))
	collector.Start(t)
	collector.Write(t, appContainer, nil, line("after"))
	received(t, destination, "after")
	received(t, destination, "while down")
	collector.Stop(t)

	counts := map[string]int{}
	for _, l := range destination.Logs() {
		counts[l.Body]++
	}
	for _, message := range []string{"before 1", "before 2", "while down", "after"} {
		if counts[message] != 1 {
			t.Errorf("%q exported %d times", message, counts[message])
		}
	}
}
