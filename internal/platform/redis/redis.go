// Package redis connects to Redis.
package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"ticketing/internal/platform/retry"
)

// Connect returns a client once Redis answers PING (or ctx ends).
func Connect(ctx context.Context, addr string, poolSize int) *goredis.Client {
	rdb := goredis.NewClient(&goredis.Options{Addr: addr, PoolSize: poolSize,
		DialTimeout: time.Second, ReadTimeout: 500 * time.Millisecond, WriteTimeout: 500 * time.Millisecond})
	_ = retry.Until(ctx, "redis", func() error { return rdb.Ping(ctx).Err() })
	return rdb
}
