package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const reconnectMin = 100 * time.Millisecond

// Client opens broker connections that survive outages. It holds no connection
// itself, so a service starts and serves requests while the broker is down.
type Client struct {
	url                   string
	timeout, reconnectMax time.Duration
}

func New(url string, timeout, reconnectMax time.Duration) (*Client, error) {
	if _, err := amqp.ParseURI(url); err != nil {
		return nil, errors.New("invalid RABBITMQ_URL")
	}
	return &Client{url: url, timeout: timeout, reconnectMax: reconnectMax}, nil
}

// Run calls fn with a connection of its own on which the topology is declared.
// When the connection or fn fails, it backs off and calls fn again with a new
// connection. It returns once ctx ends and fn has returned; fn then has the
// connect timeout to finish what it started before the connection is cut.
func (c *Client) Run(ctx context.Context, fn func(context.Context, *amqp.Connection) error) {
	delay := reconnectMin
	for ctx.Err() == nil {
		healthy, err := c.connect(ctx, fn)
		if ctx.Err() != nil {
			return
		}
		if healthy > c.reconnectMax {
			delay = reconnectMin
		}
		wait := delay/2 + rand.N(delay/2+1)
		slog.Error("rabbitmq unavailable, reconnecting", "error", err, "retry_in", wait.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		delay = max(reconnectMin, min(delay*2, c.reconnectMax))
	}
}

// Do calls fn once, with a connection as Run gives it.
func (c *Client) Do(ctx context.Context, fn func(context.Context, *amqp.Connection) error) error {
	_, err := c.connect(ctx, fn)
	return err
}

// connect also reports how long the connection was in use.
func (c *Client) connect(ctx context.Context, fn func(context.Context, *amqp.Connection) error) (time.Duration, error) {
	conn, err := Open(c.url, c.timeout)
	if err != nil {
		return 0, err
	}
	start := time.Now()
	finished := make(chan struct{})
	defer func() {
		close(finished)
		conn.CloseDeadline(time.Now().Add(c.timeout))
	}()
	// A broker that stops reading holds calls without a timeout forever.
	defer context.AfterFunc(ctx, func() {
		select {
		case <-finished:
		case <-time.After(c.timeout):
			conn.CloseDeadline(time.Now())
		}
	})()
	if err := Declare(conn); err != nil {
		return 0, err
	}
	err = fn(ctx, conn)
	return time.Since(start), err
}
