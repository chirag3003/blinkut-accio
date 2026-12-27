package integration

import (
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	metrics "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

// Receiver is an OTLP/HTTP collector that keeps what is exported to it, by the
// services or by the real Collector. Pass Env to the processes whose telemetry
// a test reads. Exports are
// asynchronous, so wait for them with Eventually.
type Receiver struct {
	server *httptest.Server
	stall  chan struct{}

	mu      sync.Mutex
	stalled bool
	refused map[string]bool
	header  http.Header // Of the latest export.
	spans   []Span
	logs    []Log
	// The last point of each series: the services report totals since they started.
	points map[string]Point
}

// Span is one exported span. IDs are in hex.
type Span struct {
	Service, Name, TraceID, SpanID, ParentID, Status string
	Attributes                                       map[string]string
	Links                                            []string // Trace IDs.
}

// Log is one exported log record. IDs are in hex.
type Log struct {
	Resource, Attributes                map[string]string
	Body, SeverityText, TraceID, SpanID string
	Severity                            int
	Time                                time.Time
}

// Point is the latest value of one series of one process: the value of a
// cumulative sum or gauge, the total of a delta sum, or the count of a
// histogram.
type Point struct {
	Service, Instance, Metric string
	Attributes                map[string]string
	Value                     float64
	Sum                       float64 // Of a histogram's observations.
}

func NewReceiver(t *testing.T) *Receiver {
	t.Helper()
	r := &Receiver{points: map[string]Point{}, refused: map[string]bool{}, stall: make(chan struct{})}
	r.server = httptest.NewServer(http.HandlerFunc(r.receive))
	t.Cleanup(func() {
		close(r.stall)
		r.server.Close()
	})
	return r
}

// Env points a process at the receiver and makes it export often.
func (r *Receiver) Env() []string {
	return []string{"OTEL_EXPORTER_OTLP_ENDPOINT=" + r.server.URL, "OTEL_BSP_SCHEDULE_DELAY=100", "OTEL_METRIC_EXPORT_INTERVAL=200"}
}

// Stall makes every later export hang until the test ends.
func (r *Receiver) Stall() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stalled = true
}

// Refuse answers later exports to a path with an error that is not retried.
func (r *Receiver) Refuse(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused[path] = true
}

// Stop refuses every later export.
func (r *Receiver) Stop() {
	r.server.Listener.Close()
	r.server.CloseClientConnections()
}

func (r *Receiver) receive(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	stalled, refused := r.stalled, r.refused[req.URL.Path]
	r.header = req.Header.Clone()
	r.mu.Unlock()
	if refused {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if stalled {
		select {
		case <-r.stall:
		case <-req.Context().Done():
		}
		return
	}
	body := io.Reader(req.Body)
	if req.Header.Get("Content-Encoding") == "gzip" {
		zipped, err := gzip.NewReader(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body = zipped
	}
	data, err := io.ReadAll(body)
	if err == nil {
		switch req.URL.Path {
		case "/v1/traces":
			err = r.addSpans(data)
		case "/v1/metrics":
			err = r.addPoints(data)
		case "/v1/logs":
			err = r.addLogs(data)
		}
	}
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
}

func (r *Receiver) addSpans(data []byte) error {
	var export coltrace.ExportTraceServiceRequest
	if err := proto.Unmarshal(data, &export); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, resource := range export.ResourceSpans {
		service := attributes(resource.Resource.GetAttributes())["service.name"]
		for _, scope := range resource.ScopeSpans {
			for _, s := range scope.Spans {
				span := Span{
					Service: service, Name: s.Name, Attributes: attributes(s.Attributes), Status: s.Status.GetMessage(),
					TraceID: hex.EncodeToString(s.TraceId), SpanID: hex.EncodeToString(s.SpanId), ParentID: hex.EncodeToString(s.ParentSpanId),
				}
				for _, link := range s.Links {
					span.Links = append(span.Links, hex.EncodeToString(link.TraceId))
				}
				for _, event := range s.Events {
					for key, value := range attributes(event.Attributes) {
						span.Attributes[event.Name+"."+key] = value
					}
				}
				r.spans = append(r.spans, span)
			}
		}
	}
	return nil
}

func (r *Receiver) addPoints(data []byte) error {
	var export colmetrics.ExportMetricsServiceRequest
	if err := proto.Unmarshal(data, &export); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, resource := range export.ResourceMetrics {
		source := attributes(resource.Resource.GetAttributes())
		for _, scope := range resource.ScopeMetrics {
			for _, m := range scope.Metrics {
				delta := m.GetSum().GetAggregationTemporality() == metrics.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
				add := func(attrs []*common.KeyValue, value, sum float64) {
					p := Point{Service: source["service.name"], Instance: source["service.instance.id"], Metric: m.Name, Attributes: attributes(attrs), Value: value, Sum: sum}
					series, _ := json.Marshal([]any{p.Service, p.Instance, p.Metric, p.Attributes})
					if delta {
						p.Value += r.points[string(series)].Value
					}
					r.points[string(series)] = p
				}
				var numbers []*metrics.NumberDataPoint
				switch data := m.Data.(type) {
				case *metrics.Metric_Sum:
					numbers = data.Sum.DataPoints
				case *metrics.Metric_Gauge:
					numbers = data.Gauge.DataPoints
				case *metrics.Metric_Histogram:
					for _, p := range data.Histogram.DataPoints {
						add(p.Attributes, float64(p.Count), p.GetSum())
					}
				}
				for _, p := range numbers {
					add(p.Attributes, p.GetAsDouble()+float64(p.GetAsInt()), 0)
				}
			}
		}
	}
	return nil
}

func (r *Receiver) addLogs(data []byte) error {
	var export collogs.ExportLogsServiceRequest
	if err := proto.Unmarshal(data, &export); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, resource := range export.ResourceLogs {
		source := attributes(resource.Resource.GetAttributes())
		for _, scope := range resource.ScopeLogs {
			for _, l := range scope.LogRecords {
				r.logs = append(r.logs, Log{
					Resource: source, Attributes: attributes(l.Attributes), Body: l.Body.GetStringValue(),
					SeverityText: l.SeverityText, Severity: int(l.SeverityNumber), Time: time.Unix(0, int64(l.TimeUnixNano)).UTC(),
					TraceID: hex.EncodeToString(l.TraceId), SpanID: hex.EncodeToString(l.SpanId),
				})
			}
		}
	}
	return nil
}

// Logs returns the log records received so far.
func (r *Receiver) Logs() []Log {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.logs)
}

// Header returns a header of the latest export.
func (r *Receiver) Header(name string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.header.Get(name)
}

func attributes(list []*common.KeyValue) map[string]string {
	out := make(map[string]string, len(list))
	for _, kv := range list {
		switch v := kv.Value.GetValue().(type) {
		case *common.AnyValue_StringValue:
			out[kv.Key] = v.StringValue
		default:
			text, _ := json.Marshal(v)
			var field map[string]any
			json.Unmarshal(text, &field)
			for _, value := range field {
				raw, _ := json.Marshal(value)
				out[kv.Key] = strings.Trim(string(raw), `"`)
			}
		}
	}
	return out
}

// Spans returns the spans received so far.
func (r *Receiver) Spans() []Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.spans)
}

// Span reports whether a span of the service has all these attributes.
func (r *Receiver) Span(service string, want map[string]string) bool {
	return slices.ContainsFunc(r.Spans(), func(s Span) bool { return s.Service == service && has(s.Attributes, want) })
}

// Points returns the series of a metric, one per process and attribute set.
func (r *Receiver) Points(metric string) []Point {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(slices.Collect(maps.Values(r.points)), func(p Point) bool { return p.Metric != metric })
}

// Total adds up a metric over the service's processes and every series that
// has all these attributes.
func (r *Receiver) Total(service, metric string, want map[string]string) float64 {
	var total float64
	for _, p := range r.Points(metric) {
		if p.Service == service && has(p.Attributes, want) {
			total += p.Value
		}
	}
	return total
}

// Sum adds up the observations of a histogram, as Total does its count.
func (r *Receiver) Sum(service, metric string, want map[string]string) float64 {
	var sum float64
	for _, p := range r.Points(metric) {
		if p.Service == service && has(p.Attributes, want) {
			sum += p.Sum
		}
	}
	return sum
}

// Texts returns every name, status and attribute that was exported, to search
// for what must never leave a service.
func (r *Receiver) Texts() []string {
	var out []string
	add := func(attrs map[string]string) {
		for key, value := range attrs {
			out = append(out, key+": "+value)
		}
	}
	for _, s := range r.Spans() {
		out = append(out, s.Name, s.Status)
		add(s.Attributes)
	}
	for _, l := range r.Logs() {
		out = append(out, l.Body)
		add(l.Attributes)
		add(l.Resource)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.points {
		out = append(out, p.Metric)
		add(p.Attributes)
	}
	return out
}

func has(got, want map[string]string) bool {
	for key, value := range want {
		if got[key] != value {
			return false
		}
	}
	return true
}

// LogLines decodes the current run's log, whose every line must be a JSON
// record with the fields that each line has.
func (p *Process) LogLines(t *testing.T) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(string(p.Logs(t))) {
		var record map[string]any
		if !strings.HasSuffix(line, "\n") {
			break // Still being written.
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Errorf("%s logged a line that is not JSON: %s", p.name, line)
			continue
		}
		for _, field := range []string{"timestamp", "severity", "message", "service", "environment"} {
			if text, _ := record[field].(string); text == "" {
				t.Errorf("%s logged a line without %s: %s", p.name, field, line)
			}
		}
		lines = append(lines, record)
	}
	return lines
}

// Logged returns the first line that has all these fields, or nil.
func (p *Process) Logged(t *testing.T, want map[string]any) map[string]any {
	t.Helper()
next:
	for _, line := range p.LogLines(t) {
		for key, value := range want {
			if line[key] != value {
				continue next
			}
		}
		return line
	}
	return nil
}
