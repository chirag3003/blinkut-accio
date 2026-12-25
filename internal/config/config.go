package config

import (
	"cmp"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr        string
	DatabaseURL     string
	RedisURL        string
	RabbitMQURL     string
	CatalogURL      string
	ProxyMaxConns   int
	Pools           map[string]int32
	RedisPoolSize   int
	ConnectTimeout  time.Duration
	ShutdownTimeout time.Duration
	ReadTimeout     time.Duration
	ProxyTimeout    time.Duration
}

func Load(service string) (Config, error) {
	c := Config{
		DatabaseURL:    os.Getenv("DATABASE_URL"),
		ConnectTimeout: 5 * time.Second, ShutdownTimeout: 10 * time.Second,
		ReadTimeout: 5 * time.Second, ProxyTimeout: 3 * time.Second,
	}
	if c.DatabaseURL == "" {
		return Config{}, fmt.Errorf("%s: DATABASE_URL is required", service)
	}
	switch service {
	case "gateway":
		c.HTTPAddr, c.Pools = ":8080", map[string]int32{"auth": 10}
		c.CatalogURL = cmp.Or(os.Getenv("CATALOG_URL"), "http://127.0.0.1:8083")
		max, err := PositiveInt("PROXY_MAX_CONNS", 256)
		if err != nil {
			return Config{}, err
		}
		c.ProxyMaxConns = max
	case "inventory":
		c.HTTPAddr, c.Pools = ":8081", map[string]int32{"customer": 35, "critical": 10, "background": 5}
	case "checkout":
		c.HTTPAddr, c.Pools = ":8082", map[string]int32{"customer": 20, "payments": 10, "background": 5}
	case "catalog":
		c.HTTPAddr, c.Pools = ":8083", map[string]int32{"customer": 15, "background": 5}
	case "notification":
		c.Pools = map[string]int32{"ingestion": 5, "delivery": 5}
	default:
		return Config{}, fmt.Errorf("unknown service %q", service)
	}
	if c.HTTPAddr != "" {
		c.HTTPAddr = cmp.Or(os.Getenv("HTTP_ADDR"), c.HTTPAddr)
	}
	if service == "gateway" || service == "inventory" || service == "catalog" {
		c.RedisURL = os.Getenv("REDIS_URL")
		if c.RedisURL == "" {
			return Config{}, fmt.Errorf("%s: REDIS_URL is required", service)
		}
		size, err := PositiveInt("REDIS_POOL_SIZE", 10)
		if err != nil {
			return Config{}, err
		}
		c.RedisPoolSize = size
	}
	if service != "gateway" {
		c.RabbitMQURL = os.Getenv("RABBITMQ_URL")
		if c.RabbitMQURL == "" {
			return Config{}, fmt.Errorf("%s: RABBITMQ_URL is required", service)
		}
	}
	for name, def := range c.Pools {
		size, err := PositiveInt("PG_"+strings.ToUpper(name)+"_MAX", int(def))
		if err != nil {
			return Config{}, err
		}
		c.Pools[name] = int32(size)
	}
	for key, dst := range map[string]*time.Duration{
		"CONNECT_TIMEOUT": &c.ConnectTimeout, "SHUTDOWN_TIMEOUT": &c.ShutdownTimeout,
		"HTTP_READ_TIMEOUT": &c.ReadTimeout, "PROXY_TIMEOUT": &c.ProxyTimeout,
	} {
		d, err := Duration(key, *dst)
		if err != nil {
			return Config{}, err
		}
		*dst = d
	}
	return c, nil
}

func PositiveInt(key string, fallback int) (int, error) {
	s := os.Getenv(key)
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", key)
	}
	return int(n), nil
}

func Duration(key string, fallback time.Duration) (time.Duration, error) {
	s := os.Getenv(key)
	if s == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", key)
	}
	return d, nil
}
