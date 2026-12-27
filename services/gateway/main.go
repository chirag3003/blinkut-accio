package main

import (
	"blinkut/internal/service"
	"blinkut/internal/webhook"
)

func main() {
	service.Main("gateway", service.HTTP(registerRoutes, webhook.Path))
}
