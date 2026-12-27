package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"
)

// The client's own messages would not be JSON.
func init() { redis.SetLogger(logger{}) }

type logger struct{}

func (logger) Printf(ctx context.Context, format string, v ...any) {
	slog.WarnContext(ctx, "redis client", "detail", fmt.Sprintf(format, v...))
}

// New needs no reachable server: the client connects when it is used.
func New(url string, size int) (*redis.Client, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid REDIS_URL")
	}
	opts.PoolSize, opts.MaxActiveConns = size, size
	opts.PipelinePoolSize = -1
	opts.ContextTimeoutEnabled = true
	client := redis.NewClient(opts)
	hook, err := newLatencyHook()
	if err != nil {
		return nil, err
	}
	client.AddHook(hook)
	return client, nil
}

// Open also fails if the server does not answer.
func Open(ctx context.Context, url string, size int) (*redis.Client, error) {
	client, err := New(url, size)
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, errors.New("cannot connect using REDIS_URL")
	}
	return client, nil
}
