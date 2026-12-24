package main

import (
	"blinkut/internal/middleware"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App) {
	app.Get("/healthz", middleware.Health)
}
