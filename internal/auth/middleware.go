package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/gofiber/fiber/v3"
)

type claimsKey struct{}

func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(Claims)
	return c, ok
}

func WithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, claims)
}

// RequireCustomer verifies the Bearer JWT locally and stores the verified
// claims in the request context. Forged identity headers are never read.
func RequireCustomer(verifier *Verifier) fiber.Handler {
	return func(c fiber.Ctx) error {
		header := c.Get("Authorization")
		token, ok := strings.CutPrefix(header, "Bearer ")
		if !ok || token == "" {
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
		}
		if verifier == nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
		}
		claims, err := verifier.Verify(c.Context(), token)
		if err != nil {
			if errors.Is(err, ErrNoKeys) {
				return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
			}
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
		}
		c.SetContext(WithClaims(c.Context(), claims))
		return c.Next()
	}
}
