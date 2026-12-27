package main

import (
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestWaitingRoomDurationUnit verifies waiting_room.wait.duration is exported
// in seconds with boundaries suited to queue waits.
func TestWaitingRoomDurationUnit(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	w := &waitingRoom{}
	if err := w.initMetrics(); err != nil {
		t.Fatal(err)
	}
	w.waitDuration.Record(t.Context(), 1.25)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "waiting_room.wait.duration" {
				continue
			}
			if m.Unit != "s" {
				t.Fatalf("unit = %q, want %q", m.Unit, "s")
			}
			hist := m.Data.(metricdata.Histogram[float64]).DataPoints[0]
			if hist.Count != 1 || hist.Sum != 1.25 {
				t.Fatalf("got count=%d sum=%v, want count=1 sum=1.25", hist.Count, hist.Sum)
			}
			if len(hist.Bounds) < 8 || hist.Bounds[0] > 0.1 || hist.Bounds[len(hist.Bounds)-1] < 60 {
				t.Fatalf("bucket boundaries %v do not fit queue waits in seconds", hist.Bounds)
			}
			return
		}
	}
	t.Fatal("waiting_room.wait.duration was not exported")
}
