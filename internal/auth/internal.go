package auth

import (
	"crypto/subtle"
	"net/http"

	"github.com/gofiber/fiber/v3"
)

const (
	HeaderServiceName    = "X-Service-Name"
	HeaderInternalSecret = "X-Internal-Secret"
)

type InternalAuth struct {
	secrets map[string]string
}

func NewInternalAuth(secrets map[string]string) *InternalAuth {
	copied := make(map[string]string, len(secrets))
	for k, v := range secrets {
		if k != "" && v != "" {
			copied[k] = v
		}
	}
	return &InternalAuth{secrets: copied}
}

// Allow authenticates a calling service using its caller-specific static secret
// and authorizes it against the route's allowlist. Customer JWTs are ignored.
func (a *InternalAuth) Allow(callers ...string) fiber.Handler {
	allowed := make(map[string]struct{}, len(callers))
	for _, caller := range callers {
		if caller != "" {
			allowed[caller] = struct{}{}
		}
	}
	return func(c fiber.Ctx) error {
		caller := c.Get(HeaderServiceName)
		secret := c.Get(HeaderInternalSecret)
		if caller == "" || secret == "" {
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
		}
		expected := a.secrets[caller]
		if expected == "" || subtle.ConstantTimeCompare([]byte(secret), []byte(expected)) != 1 {
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"code": "UNAUTHORIZED"})
		}
		if _, ok := allowed[caller]; !ok {
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"code": "FORBIDDEN"})
		}
		return c.Next()
	}
}

func SetInternalHeaders(req *http.Request, caller, secret string) {
	req.Header.Set(HeaderServiceName, caller)
	req.Header.Set(HeaderInternalSecret, secret)
}
