// Package retry holds jittered backoff and the wait-for-dependency loop.
package retry

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"
)

// Backoff is exponential with full jitter, so retries from many clients spread out.
// It returns a duration in (0, min(base*2^attempt, ceiling)].
func Backoff(attempt int, base, ceiling time.Duration) time.Duration {
	d := base << min(max(attempt, 0), 10)
	if d > ceiling || d <= 0 {
		d = ceiling
	}
	return time.Duration(rand.Int64N(int64(d)) + 1)
}

// Until runs fn until it succeeds or ctx ends: dependencies may start after us.
func Until(ctx context.Context, what string, fn func() error) error {
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil {
			slog.Info("connected", "dep", what)
			return nil
		}
		slog.Warn("waiting for dependency", "dep", what, "attempt", attempt, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(Backoff(attempt, 500*time.Millisecond, 5*time.Second)):
		}
	}
}
