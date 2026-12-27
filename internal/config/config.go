package config

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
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
	InventoryURL    string
	CheckoutURL     string
	JWKSURL         string
	ProxyMaxConns   int
	Pools           map[string]int32
	RedisPoolSize   int
	ConnectTimeout  time.Duration
	ShutdownTimeout time.Duration
	ReadTimeout     time.Duration
	ProxyTimeout    time.Duration

	EvalEnabled            bool
	EvalCleanupInterval    time.Duration
	JWTSigningKeyID        string
	JWTSigningKeyFile      string
	JWTSigningKeyPEM       string
	JWTExtraPublicKeyFiles map[string]string
	JWTAccessTTL           time.Duration
	JWTClockSkew           time.Duration
	JWKSRefreshInterval    time.Duration
	JWKSUnknownKeyCooldown time.Duration
	InternalSecrets        map[string]string
	RabbitMQReconnectMax   time.Duration
}

var knownServices = []string{"gateway", "inventory", "checkout", "catalog", "notification"}

// requiredSecrets names the callers whose INTERNAL_SECRET_<CALLER> a service
// cannot do without: itself if it calls another service, and everyone that its
// internal routes accept. Gateway calls them only for evaluation setup.
var requiredSecrets = map[string][]string{
	"inventory": {"gateway", "inventory", "checkout", "catalog"},
	"checkout":  {"checkout"},
	"catalog":   {"gateway", "inventory"},
}

func Load(service string) (Config, error) {
	dbURL, err := Secret("DATABASE_URL")
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", service, err)
	}
	if dbURL == "" {
		return Config{}, fmt.Errorf("%s: DATABASE_URL is required", service)
	}
	c := Config{
		DatabaseURL:            dbURL,
		ConnectTimeout:         5 * time.Second,
		ShutdownTimeout:        10 * time.Second,
		ReadTimeout:            5 * time.Second,
		ProxyTimeout:           3 * time.Second,
		RabbitMQReconnectMax:   5 * time.Second,
		EvalCleanupInterval:    time.Minute,
		JWTSigningKeyID:        cmp.Or(os.Getenv("JWT_SIGNING_KEY_ID"), "blinkut-key-01"),
		JWTAccessTTL:           15 * time.Minute,
		JWTClockSkew:           30 * time.Second,
		JWKSRefreshInterval:    5 * time.Minute,
		JWKSUnknownKeyCooldown: 10 * time.Second,
		InternalSecrets:        make(map[string]string),
		JWTExtraPublicKeyFiles: make(map[string]string),
	}
	// Only the Gateway is public. The others listen beyond the host if told to.
	switch service {
	case "gateway":
		c.HTTPAddr, c.Pools = ":8080", map[string]int32{"auth": 10}
		c.CatalogURL = cmp.Or(os.Getenv("CATALOG_URL"), "http://127.0.0.1:8083")
		c.InventoryURL = cmp.Or(os.Getenv("INVENTORY_URL"), "http://127.0.0.1:8081")
		c.CheckoutURL = cmp.Or(os.Getenv("CHECKOUT_URL"), "http://127.0.0.1:8082")
		c.JWTSigningKeyFile = os.Getenv("JWT_SIGNING_KEY_FILE")
		if c.JWTSigningKeyFile != "" && (os.Getenv("JWT_SIGNING_KEY_PEM") != "" || os.Getenv("JWT_SIGNING_KEY_PEM_FILE") != "") {
			return Config{}, fmt.Errorf("%s: JWT_SIGNING_KEY_FILE and JWT_SIGNING_KEY_PEM must not both be set", service)
		}
		pemKey, err := Secret("JWT_SIGNING_KEY_PEM")
		if err != nil {
			return Config{}, fmt.Errorf("%s: %w", service, err)
		}
		c.JWTSigningKeyPEM = pemKey
		// Above the catalog group's 500 requests in flight to one upstream.
		max, err := PositiveInt("PROXY_MAX_CONNS", 512)
		if err != nil {
			return Config{}, err
		}
		c.ProxyMaxConns = max
		evalEnabled, err := Bool("EVAL_ENABLED", false)
		if err != nil {
			return Config{}, err
		}
		c.EvalEnabled = evalEnabled
		extraKeys, err := parseKeyMap(os.Getenv("JWT_EXTRA_PUBLIC_KEYS"))
		if err != nil {
			return Config{}, fmt.Errorf("JWT_EXTRA_PUBLIC_KEYS: %w", err)
		}
		c.JWTExtraPublicKeyFiles = extraKeys
	case "inventory":
		c.HTTPAddr, c.Pools = "127.0.0.1:8081", map[string]int32{"customer": 35, "critical": 10, "background": 5}
		c.JWKSURL = cmp.Or(os.Getenv("JWKS_URL"), "http://127.0.0.1:8080/.well-known/jwks.json")
		c.CatalogURL = cmp.Or(os.Getenv("CATALOG_URL"), "http://127.0.0.1:8083")
	case "checkout":
		c.HTTPAddr, c.Pools = "127.0.0.1:8082", map[string]int32{"customer": 20, "payments": 10, "background": 5}
		c.InventoryURL = cmp.Or(os.Getenv("INVENTORY_URL"), "http://127.0.0.1:8081")
		c.JWKSURL = cmp.Or(os.Getenv("JWKS_URL"), "http://127.0.0.1:8080/.well-known/jwks.json")
	case "catalog":
		c.HTTPAddr, c.Pools = "127.0.0.1:8083", map[string]int32{"customer": 15, "background": 5}
	case "notification":
		c.Pools = map[string]int32{"ingestion": 5, "delivery": 5}
	default:
		return Config{}, fmt.Errorf("unknown service %q", service)
	}
	if c.HTTPAddr != "" {
		c.HTTPAddr = cmp.Or(os.Getenv("HTTP_ADDR"), c.HTTPAddr)
	}
	if service == "gateway" || service == "inventory" || service == "catalog" {
		redisURL, err := Secret("REDIS_URL")
		if err != nil {
			return Config{}, fmt.Errorf("%s: %w", service, err)
		}
		if redisURL == "" {
			return Config{}, fmt.Errorf("%s: REDIS_URL is required", service)
		}
		c.RedisURL = redisURL
		size, err := PositiveInt("REDIS_POOL_SIZE", 10)
		if err != nil {
			return Config{}, err
		}
		c.RedisPoolSize = size
	}
	if service != "gateway" {
		rmqURL, err := Secret("RABBITMQ_URL")
		if err != nil {
			return Config{}, fmt.Errorf("%s: %w", service, err)
		}
		if rmqURL == "" {
			return Config{}, fmt.Errorf("%s: RABBITMQ_URL is required", service)
		}
		c.RabbitMQURL = rmqURL
	}
	required := requiredSecrets[service]
	if c.EvalEnabled {
		required = []string{"gateway"}
	}
	for _, caller := range knownServices {
		key := "INTERNAL_SECRET_" + strings.ToUpper(caller)
		secret, err := Secret(key)
		if err != nil {
			return Config{}, fmt.Errorf("%s: %w", service, err)
		}
		if secret != "" {
			c.InternalSecrets[caller] = secret
		} else if slices.Contains(required, caller) {
			return Config{}, fmt.Errorf("%s: %s is required", service, key)
		}
	}
	for name, def := range c.Pools {
		size, err := PositiveInt("PG_"+strings.ToUpper(name)+"_MAX", int(def))
		if err != nil {
			return Config{}, err
		}
		c.Pools[name] = int32(size)
	}
	durations := map[string]*time.Duration{"CONNECT_TIMEOUT": &c.ConnectTimeout, "SHUTDOWN_TIMEOUT": &c.ShutdownTimeout}
	if c.HTTPAddr != "" {
		durations["HTTP_READ_TIMEOUT"], durations["PROXY_TIMEOUT"] = &c.ReadTimeout, &c.ProxyTimeout
	}
	if c.RabbitMQURL != "" {
		durations["RABBITMQ_RECONNECT_MAX"] = &c.RabbitMQReconnectMax
	}
	if service == "gateway" {
		durations["JWT_ACCESS_TTL"], durations["JWT_CLOCK_SKEW"] = &c.JWTAccessTTL, &c.JWTClockSkew
		durations["EVAL_CLEANUP_INTERVAL"] = &c.EvalCleanupInterval
	}
	if c.JWKSURL != "" {
		durations["JWT_CLOCK_SKEW"] = &c.JWTClockSkew
		durations["JWKS_REFRESH_INTERVAL"], durations["JWKS_UNKNOWN_KEY_COOLDOWN"] = &c.JWKSRefreshInterval, &c.JWKSUnknownKeyCooldown
	}
	for key, dst := range durations {
		d, err := Duration(key, *dst)
		if err != nil {
			return Config{}, err
		}
		*dst = d
	}
	return c, nil
}

// Secret resolves a credential from name or name+"_FILE". When read from a
// file, trailing CR/LF characters are stripped. It rejects conflicting inputs
// and missing, empty or unreadable files without printing any secret value or
// file contents. It returns ("", nil) when neither variable is set.
func Secret(name string) (string, error) {
	direct := os.Getenv(name)
	fileKey := name + "_FILE"
	file := os.Getenv(fileKey)
	if direct != "" && file != "" {
		return "", fmt.Errorf("%s and %s must not both be set", name, fileKey)
	}
	if file == "" {
		return direct, nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return "", fmt.Errorf("read %s: %w", fileKey, pathErr.Err)
		}
		return "", fmt.Errorf("read %s: cannot read file", fileKey)
	}
	val := strings.TrimRight(string(data), "\r\n")
	if strings.TrimSpace(val) == "" {
		return "", fmt.Errorf("%s is empty", fileKey)
	}
	return val, nil
}

func PositiveInt(key string, fallback int) (int, error) {
	return parse(key, fallback, "a positive integer", parseInt, func(n int) bool { return n > 0 })
}

func NonNegativeInt(key string, fallback int) (int, error) {
	return parse(key, fallback, "a non-negative integer", parseInt, func(n int) bool { return n >= 0 })
}

func Duration(key string, fallback time.Duration) (time.Duration, error) {
	return parse(key, fallback, "a positive duration", time.ParseDuration, func(d time.Duration) bool { return d > 0 })
}

func NonNegativeDuration(key string, fallback time.Duration) (time.Duration, error) {
	return parse(key, fallback, "a non-negative duration", time.ParseDuration, func(d time.Duration) bool { return d >= 0 })
}

func PositiveFloat(key string, fallback float64) (float64, error) {
	return parse(key, fallback, "a positive number", parseFloat, func(f float64) bool { return f > 0 && !math.IsInf(f, 0) })
}

func Probability(key string, fallback float64) (float64, error) {
	return parse(key, fallback, "between 0 and 1", parseFloat, func(f float64) bool { return f >= 0 && f <= 1 })
}

func parse[T any](key string, fallback T, want string, read func(string) (T, error), valid func(T) bool) (T, error) {
	s := os.Getenv(key)
	if s == "" {
		return fallback, nil
	}
	v, err := read(s)
	if err != nil || !valid(v) {
		var zero T
		return zero, fmt.Errorf("%s must be %s", key, want)
	}
	return v, nil
}

func parseInt(s string) (int, error) {
	n, err := strconv.ParseInt(s, 10, 32)
	return int(n), err
}

func parseFloat(s string) (float64, error) { return strconv.ParseFloat(s, 64) }

func Bool(key string, fallback bool) (bool, error) {
	s := os.Getenv(key)
	if s == "" {
		return fallback, nil
	}
	switch s {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be true or false", key)
	}
}

func parseKeyMap(raw string) (map[string]string, error) {
	out := make(map[string]string)
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		kid, path, ok := strings.Cut(entry, "=")
		kid, path = strings.TrimSpace(kid), strings.TrimSpace(path)
		if !ok || kid == "" || path == "" {
			return nil, fmt.Errorf("expected kid=path pairs")
		}
		out[kid] = path
	}
	return out, nil
}
