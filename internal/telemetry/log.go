package telemetry

import (
	"cmp"
	"context"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/trace"
)

// Environment names the deployment in every log line and export.
func Environment() string { return cmp.Or(os.Getenv("ENVIRONMENT"), "local") }

// NewLogger writes each record to w as one line of JSON, redacted, with what
// the record's context knows: correlation, trace, span and annotations.
func NewLogger(w io.Writer, service string) *slog.Logger {
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{ReplaceAttr: replaceAttr})
	return slog.New(&contextHandler{next: handler}).With("service", service, "environment", Environment())
}

// Logger is the default logger bound to what ctx knows.
func Logger(ctx context.Context) *slog.Logger {
	handler := slog.Default().Handler()
	if h, ok := handler.(*contextHandler); ok {
		bound := *h
		bound.ctx = ctx
		handler = &bound
	}
	return slog.New(handler)
}

type fieldsKey struct{}

// fields are the business IDs of one request or job, under their log keys.
type fields struct {
	mu    sync.Mutex
	attrs []slog.Attr
}

func (f *fields) add(args []any) {
	var record slog.Record
	record.Add(args...)
	f.mu.Lock()
	defer f.mu.Unlock()
	record.Attrs(func(a slog.Attr) bool {
		f.attrs = append(slices.DeleteFunc(f.attrs, func(old slog.Attr) bool { return old.Key == a.Key }), a)
		return true
	})
}

func (f *fields) list() []slog.Attr {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.attrs)
}

// With returns a context for one job or request whose log lines carry these
// keys and values, besides those ctx already has.
func With(ctx context.Context, args ...any) context.Context {
	parent, _ := ctx.Value(fieldsKey{}).(*fields)
	child := &fields{attrs: parent.list()}
	child.add(args)
	return context.WithValue(ctx, fieldsKey{}, child)
}

// Annotate adds keys and values to the request or job that ctx belongs to, so
// that its later lines, the request log included, carry them, and to the span
// of ctx. A context that neither came from HTTP nor from With gains no lines.
func Annotate(ctx context.Context, args ...any) {
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(Attributes(args...)...)
	}
	if f, ok := ctx.Value(fieldsKey{}).(*fields); ok {
		f.add(args)
	}
}

// contextHandler adds what a context knows to each record. It does not support
// groups, which no service uses.
type contextHandler struct {
	next slog.Handler
	ctx  context.Context // Set by Logger, or nil to use the one of each call.
	keys []string        // Added by With, and so not to be repeated.
}

func (h *contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *contextHandler) Handle(ctx context.Context, record slog.Record) error {
	if h.ctx != nil {
		ctx = h.ctx
	}
	used := slices.Clone(h.keys)
	record.Attrs(func(a slog.Attr) bool {
		used = append(used, a.Key)
		return true
	})
	var attrs []slog.Attr
	if id := CorrelationID(ctx); id != "" {
		attrs = append(attrs, slog.String("correlation_id", id))
	}
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		attrs = append(attrs, slog.String("trace_id", span.TraceID().String()), slog.String("span_id", span.SpanID().String()))
	}
	known, _ := ctx.Value(fieldsKey{}).(*fields)
	record = record.Clone()
	for _, a := range append(attrs, known.list()...) {
		if !slices.Contains(used, a.Key) {
			record.AddAttrs(a)
		}
	}
	return h.next.Handle(ctx, record)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	out := *h
	out.next, out.keys = h.next.WithAttrs(attrs), slices.Clone(h.keys)
	for _, a := range attrs {
		out.keys = append(out.keys, a.Key)
	}
	return &out
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	out := *h
	out.next = h.next.WithGroup(name)
	return &out
}
