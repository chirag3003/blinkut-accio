package service

import (
	"context"
	"net"
	"slices"
	"testing"
	"time"

	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

// Clients are closed once a run has returned, so its workers must have ended
// by then, also when the server never got to listen.
func TestWorkersEndWithTheRun(t *testing.T) {
	taken, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	for name, addr := range map[string]string{"shutdown": "127.0.0.1:0", "failed bind": taken.Addr().String()} {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer stop()
			var ended []string
			r := &Resources{Config: config.Config{HTTPAddr: addr, ShutdownTimeout: time.Second}}
			err := HTTP(func(_ *fiber.App, r *Resources) error {
				r.OnStop(func() { ended = append(ended, "cleanup") })
				r.Go(func(ctx context.Context) {
					<-ctx.Done()
					time.Sleep(20 * time.Millisecond) // It finishes what it started.
					ended = append(ended, "worker")
				})
				return nil
			})(ctx, r)
			r.Stop()
			if failed := err != nil; failed != (name == "failed bind") {
				t.Fatalf("run: %v", err)
			}
			if !slices.Equal(ended, []string{"worker", "cleanup"}) {
				t.Fatalf("ended: %v, want the worker and then the cleanup", ended)
			}
		})
	}
}
