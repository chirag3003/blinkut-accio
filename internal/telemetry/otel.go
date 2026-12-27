package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

// Start keeps trace context available locally even without a collector.
func Start(ctx context.Context, name string, timeout time.Duration) (func(), error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {
		slog.Warn("OpenTelemetry export failed")
	}))
	// The instance tells replicas apart, whose totals would otherwise overwrite
	// each other.
	res := resource.NewSchemaless(attribute.String("service.name", name),
		attribute.String("service.instance.id", uuid.NewString()),
		attribute.String("deployment.environment.name", Environment()))
	tracing := []trace.TracerProviderOption{trace.WithResource(res)}
	metrics := []metric.Option{metric.WithResource(res)}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		spans, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, errors.New("cannot configure OTLP traces")
		}
		points, err := otlpmetrichttp.New(ctx)
		if err != nil {
			spans.Shutdown(ctx)
			return nil, errors.New("cannot configure OTLP metrics")
		}
		tracing = append(tracing, trace.WithBatcher(spans))
		metrics = append(metrics, metric.WithReader(metric.NewPeriodicReader(points)))
	}
	tp := trace.NewTracerProvider(tracing...)
	mp := metric.NewMeterProvider(metrics...)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		tp.Shutdown(ctx)
		mp.Shutdown(ctx)
	}, nil
}
