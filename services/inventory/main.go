package main

import "blinkut/internal/service"

func main() {
	service.Main("inventory", service.HTTP(registerRoutes))
}
