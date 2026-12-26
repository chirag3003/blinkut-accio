package auth

import (
	"blinkut/internal/telemetry"
	"context"
	"errors"
	"strings"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

type claimsKey struct{}

func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(Claims)
	return c, ok
}

func WithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, claims)
}

// CustomerFromContext returns the Customer and session that RequireCustomer
// admitted. Verify has checked that both are UUIDs.
func CustomerFromContext(ctx context.Context) (customerID, sessionID uuid.UUID) {
	claims, _ := ClaimsFromContext(ctx)
	customerID, _ = uuid.Parse(claims.Sub)
	sessionID, _ = uuid.Parse(claims.Sid)
	return customerID, sessionID
}

// RequireCustomer verifies the Bearer JWT locally and stores the verified
// claims in the request context. Forged identity headers are never read. A
// check may still refuse the claims with ErrInvalidToken; any other error of
// one means that it cannot tell.
func RequireCustomer(verifier *Verifier, checks ...func(context.Context, Claims) error) fiber.Handler {
	refuse := func(c fiber.Ctx, status int, code string) error {
		c.Set("Cache-Control", "no-store")
		return c.Status(status).JSON(fiber.Map{"code": code})
	}
	return func(c fiber.Ctx) error {
		header := c.Get("Authorization")
		token, ok := strings.CutPrefix(header, "Bearer ")
		if !ok || token == "" {
			return refuse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
		}
		if verifier == nil {
			return refuse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
		claims, err := verifier.Verify(c.Context(), token)
		if errors.Is(err, ErrNoKeys) {
			return refuse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
		}
		if err != nil {
			return refuse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
		}
		for _, check := range checks {
			if err := check(c.Context(), claims); errors.Is(err, ErrInvalidToken) {
				return refuse(c, fiber.StatusUnauthorized, "UNAUTHORIZED")
			} else if err != nil {
				telemetry.Logger(c.Context()).Warn("session check unavailable", "error", err)
				return refuse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
			}
		}
		c.SetContext(WithClaims(c.Context(), claims))
		return c.Next()
	}
}
