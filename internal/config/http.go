package config

import "os"

func HTTPAddr(fallback string) string {
	if addr := os.Getenv("HTTP_ADDR"); addr != "" {
		return addr
	}
	return fallback
}
