package main

import (
	"errors"
	"net/url"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type proxy struct {
	origin  string
	client  *fasthttp.HostClient
	timeout time.Duration
}

func newProxy(target string, cfg config.Config) (*proxy, error) {
	u, err := url.Parse(target)
	if err != nil || u.Hostname() == "" || u.User != nil ||
		(u.Scheme != "http" && u.Scheme != "https") ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid downstream URL")
	}
	return &proxy{
		origin:  u.Scheme + "://" + u.Host,
		timeout: cfg.ProxyTimeout,
		client: &fasthttp.HostClient{
			// Store IDs are opaque: an encoded slash must arrive still encoded.
			DisablePathNormalizing: true,
			Addr:                   u.Host, IsTLS: u.Scheme == "https", MaxConns: cfg.ProxyMaxConns,
			MaxIdemponentCallAttempts: 1, SecureErrorLogMessage: true,
			// Expired connections can linger for twice this long, which must stay
			// below the HTTP_READ_TIMEOUT after which services close them.
			MaxIdleConnDuration: cfg.ReadTimeout / 3,
		},
	}, nil
}

func (p *proxy) forward(path string) fiber.Handler {
	return func(c fiber.Ctx) error {
		return p.do(c, path)
	}
}

func (p *proxy) forwardParam(prefix, param string) fiber.Handler {
	return func(c fiber.Ctx) error {
		// The parameter is one segment, still encoded as the client sent it.
		return p.do(c, prefix+c.Params(param))
	}
}

func (p *proxy) do(c fiber.Ctx, path string) error {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(c.Method())
	req.SetRequestURI(p.origin + path)
	req.URI().SetQueryStringBytes(c.Request().URI().QueryString())
	req.SetBodyRaw(c.BodyRaw())
	// Start with empty headers: client identity, forwarding and service
	// credentials must never become trusted downstream assertions.
	for _, name := range []string{"Accept", "Content-Type", "Content-Encoding", "Authorization", "Idempotency-Key", "X-Signature"} {
		if value := c.Get(name); value != "" {
			req.Header.Set(name, value)
		}
	}
	req.Header.Set(telemetry.CorrelationHeader, telemetry.CorrelationID(c.Context()))
	trace := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(c.Context(), trace)
	for key, value := range trace {
		req.Header.Set(key, value)
	}
	if err := p.client.DoTimeout(req, c.Response(), p.timeout); err != nil {
		c.Response().Reset()
		return c.Status(503).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	return nil
}
