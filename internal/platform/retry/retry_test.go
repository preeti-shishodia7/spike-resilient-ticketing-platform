package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	tests := []struct {
		attempt   int
		base, max time.Duration
		ceiling   time.Duration
	}{
		{0, time.Millisecond, time.Second, time.Millisecond},
		{1, time.Millisecond, time.Second, 2 * time.Millisecond},
		{3, 100 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond},
		{40, time.Second, 32 * time.Second, 32 * time.Second},
		{-5, time.Millisecond, time.Second, time.Millisecond},
	}
	for _, tt := range tests {
		for range 200 {
			d := Backoff(tt.attempt, tt.base, tt.max)
			if d <= 0 || d > tt.ceiling {
				t.Fatalf("Backoff(%d,%v,%v) = %v, want (0,%v]", tt.attempt, tt.base, tt.max, d, tt.ceiling)
			}
		}
	}
}

func TestUntilSucceedsAfterFailures(t *testing.T) {
	calls := 0
	err := Until(context.Background(), "dep", func() error {
		if calls++; calls < 2 {
			return errors.New("not yet")
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("err %v after %d calls", err, calls)
	}
}

func TestUntilStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Until(ctx, "dep", func() error { return errors.New("down") }); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}
