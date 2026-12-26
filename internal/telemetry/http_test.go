package telemetry

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Durations are in seconds, so the boundaries must tell fast requests apart.
func TestRequestDurationBuckets(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	app := fiber.New()
	app.Use(HTTP())
	app.Get("/", func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusOK) })
	resp, err := app.Test(httptest.NewRequest("GET", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			bounds := m.Data.(metricdata.Histogram[float64]).DataPoints[0].Bounds
			if len(bounds) < 8 || bounds[0] > 0.01 || bounds[len(bounds)-1] > 60 {
				t.Fatalf("bucket boundaries %v cannot show latency in seconds", bounds)
			}
			return
		}
	}
	t.Fatal("no request duration was recorded")
}
