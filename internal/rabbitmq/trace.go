package rabbitmq

import (
	"context"

	"blinkut/internal/telemetry"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// headerCarrier holds trace context in a message's headers.
type headerCarrier amqp.Table

func (h headerCarrier) Get(key string) string {
	value, _ := h[key].(string)
	return value
}

func (h headerCarrier) Set(key, value string) { h[key] = value }

func (h headerCarrier) Keys() []string {
	keys := make([]string, 0, len(h))
	for key := range h {
		keys = append(keys, key)
	}
	return keys
}

// StartPublish starts the span of one publication of event, the envelope in
// msg, and puts its trace context in msg's headers. The publication starts a
// trace of its own; the envelope's correlation ID joins it to what caused it.
// The caller ends the span once the broker has answered.
func StartPublish(ctx context.Context, exchange string, msg *amqp.Publishing) trace.Span {
	correlationID, ids := telemetry.RecordIDs(msg.Body)
	ids = append(ids, "correlation_id", correlationID, "event_type", msg.Type)
	ctx, span := otel.Tracer("blinkut").Start(ctx, "publish "+exchange, trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(telemetry.Attributes(ids...)...))
	msg.Headers = amqp.Table{}
	otel.GetTextMapPropagator().Inject(ctx, headerCarrier(msg.Headers))
	return span
}

// StartConsume starts the span of handling one delivery. It continues the
// publication's trace, or starts one if the message carries none.
func StartConsume(ctx context.Context, name string, d amqp.Delivery) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier(d.Headers))
	return otel.Tracer("blinkut").Start(ctx, name, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(telemetry.Attributes("correlation_id", d.CorrelationId, "event_id", d.MessageId, "event_type", d.Type)...))
}
