package main

import "blinkut/internal/service"

func main() {
	service.Main("gateway", service.HTTP(registerRoutes))
}
