package redis

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

// New needs no reachable server: the client connects when it is used.
func New(url string, size int) (*redis.Client, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid REDIS_URL")
	}
	opts.PoolSize, opts.MaxActiveConns = size, size
	opts.PipelinePoolSize = -1
	opts.ContextTimeoutEnabled = true
	return redis.NewClient(opts), nil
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
