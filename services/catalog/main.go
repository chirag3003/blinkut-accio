package main

import "blinkut/internal/service"

func main() {
	service.Main("catalog", service.HTTP(registerRoutes))
}
