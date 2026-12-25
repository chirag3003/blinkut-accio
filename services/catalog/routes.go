package main

import (
	"blinkut/internal/auth"
	"blinkut/internal/service"

	"github.com/gofiber/fiber/v3"
)

func registerRoutes(app *fiber.App, r *service.Resources) error {
	internalAuth := auth.NewInternalAuth(r.Config.InternalSecrets)
	h := &catalogHandler{svc: &catalogService{pool: r.Pools["customer"]}}
	app.Post("/internal/eval/setup", internalAuth.Allow("gateway"), h.evalSetup)
	return nil
}
