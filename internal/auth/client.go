package auth

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"blinkut/internal/telemetry"
)

// InternalClient calls the internal routes of other services as one caller. It
// never follows a redirect, which would carry the secret elsewhere.
type InternalClient struct {
	http           *http.Client
	caller, secret string
}

func NewInternalClient(caller, secret string, timeout time.Duration) *InternalClient {
	return &InternalClient{caller: caller, secret: secret, http: &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Do sends one request. body is JSON, or nil for none.
func (c *InternalClient) Do(ctx context.Context, method, url string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	SetInternalHeaders(req, c.caller, c.secret)
	telemetry.Propagate(ctx, req.Header)
	return c.http.Do(req)
}

func (c *InternalClient) Close() { c.http.CloseIdleConnections() }
