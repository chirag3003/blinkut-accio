package service

import (
	"context"
	"log/slog"
	"net"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
)

// CustomerVerifier checks customer tokens against the Gateway's published keys.
func (r *Resources) CustomerVerifier() *auth.Verifier {
	return auth.NewJWKSVerifier(r.Context(), auth.VerifierConfig{
		JWKSURL:            r.Config.JWKSURL,
		RefreshInterval:    r.Config.JWKSRefreshInterval,
		MinRefreshInterval: r.Config.JWKSUnknownKeyCooldown,
		HTTPTimeout:        r.Config.ProxyTimeout,
		ClockSkew:          r.Config.JWTClockSkew,
	})
}

// Health reports process liveness without calling downstream services.
func Health(c fiber.Ctx) error { return c.SendString("ok") }

// HTTP serves the routes that register adds until ctx ends. It returns once
// the server has drained or could not start. A request to a path in ownTrace
// does not continue its caller's trace.
func HTTP(register func(*fiber.App, *Resources) error, ownTrace ...string) Run {
	return func(ctx context.Context, r *Resources) error {
		app := fiber.New(fiber.Config{ReadTimeout: r.Config.ReadTimeout, DisablePreParseMultipartForm: true})
		app.Use(telemetry.HTTP(ownTrace...))
		app.Get("/healthz", Health)
		ready, err := r.readiness()
		if err != nil {
			return err
		}
		app.Get("/readyz", ready)
		if err := register(app, r); err != nil {
			return err
		}
		return app.Listen(r.Config.HTTPAddr, fiber.ListenConfig{
			DisableStartupMessage: true,
			GracefulContext:       ctx,
			ShutdownTimeout:       r.Config.ShutdownTimeout,
			ListenerAddrFunc: func(addr net.Addr) {
				slog.Info("ready", "addr", addr.String())
			},
		})
	}
}
