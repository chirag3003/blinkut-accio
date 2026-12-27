package telemetry

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const CorrelationHeader = "X-Correlation-ID"

var validID = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)

type correlationKey struct{}

func CorrelationID(ctx context.Context) string {
	id, _ := ctx.Value(correlationKey{}).(string)
	return id
}

// WithCorrelationID restores the correlation of a request from durable work.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationKey{}, id)
}

// Propagate puts the correlation ID and trace of ctx on an outgoing request.
func Propagate(ctx context.Context, header http.Header) {
	if id := CorrelationID(ctx); id != "" {
		header.Set(CorrelationHeader, id)
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(header))
}

// DurationBuckets suit a request or call measured in seconds. OpenTelemetry's
// own defaults are meant for milliseconds.
var DurationBuckets = metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

// HTTP traces, measures and logs each request. A request continues its caller's
// trace, except on a path in ownTrace: anyone can call those, and so no caller
// may choose the trace they appear in.
func HTTP(ownTrace ...string) fiber.Handler {
	duration, _ := otel.Meter("blinkut").Float64Histogram("http.server.request.duration", metric.WithUnit("s"), DurationBuckets)
	tracer := otel.Tracer("blinkut")
	return func(c fiber.Ctx) error {
		start := time.Now()
		id := strings.Clone(c.Get(CorrelationHeader))
		if !validID.MatchString(id) {
			id = uuid.NewString()
		}
		ctx := With(WithCorrelationID(c.Context(), id))
		// Routing ignores case and a trailing slash.
		path := strings.TrimSuffix(c.Path(), "/")
		if !slices.ContainsFunc(ownTrace, func(own string) bool { return strings.EqualFold(own, path) }) {
			ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{
				"traceparent": c.Get("traceparent"), "tracestate": strings.Clone(c.Get("tracestate")),
			})
		}
		ctx, span := tracer.Start(ctx, "HTTP", trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		c.SetContext(ctx)
		err := c.Next()
		c.Set(CorrelationHeader, id)
		status := c.Response().StatusCode()
		if err != nil {
			status = 500
			var fe *fiber.Error
			if errors.As(err, &fe) {
				status = fe.Code
			}
		}
		route := c.Route().Path
		method := strings.Clone(c.Method())
		var body []byte
		if err == nil { // Otherwise the answer is not written yet.
			body = c.Response().Body()
		}
		code := outcome(status, body)
		attrs := []attribute.KeyValue{attribute.String("http.route", route), attribute.String("http.request.method", method),
			attribute.Int("http.response.status_code", status), attribute.String("outcome", code)}
		annotateRoute(c, route)
		span.SetName(method + " " + route)
		span.SetAttributes(attrs...)
		span.SetAttributes(attribute.String("correlation_id", id))
		if status >= 500 {
			span.SetStatus(otelcodes.Error, "")
		}
		elapsed := time.Since(start).Seconds()
		duration.Record(ctx, elapsed, metric.WithAttributes(attrs...))
		// The handler may have added to the context, such as a span or an ID.
		Logger(c.Context()).Info("request", "route", route, "method", method, "status", status, "outcome", code, "duration", elapsed)
		return err
	}
}

// annotateRoute records the ID that a route names, if it is one.
func annotateRoute(c fiber.Ctx, route string) {
	for part, key := range map[string]string{"/reservations/:id": "reservation_id", "/orders/:id": "order_id"} {
		if !strings.Contains(route, part) {
			continue
		}
		if id, err := uuid.Parse(c.Params("id")); err == nil {
			Annotate(c.Context(), key, id)
		}
	}
}
