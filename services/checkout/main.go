package main

import "blinkut/internal/service"

func main() {
	service.Main("checkout", service.HTTP(registerRoutes))
}
