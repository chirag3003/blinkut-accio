package main

import (
	"log"

	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

func main() {
	app := fiber.New()
	registerRoutes(app)
	log.Fatal(app.Listen(config.HTTPAddr(":8083")))
}
