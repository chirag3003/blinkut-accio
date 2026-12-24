package middleware

import "github.com/gofiber/fiber/v3"

// Health reports process liveness without calling downstream services.
func Health(c fiber.Ctx) error {
	return c.SendString("ok")
}
