package payments

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var breakerState = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "psp_circuit_breaker_state", Help: "0 closed, 1 half-open, 2 open."})

// Breaker is a small circuit breaker: after threshold consecutive failures it opens
// for cooldown, then lets one probe through (half-open).
type Breaker struct {
	mu        sync.Mutex
	fails     int
	openUntil time.Time
	probing   bool
	threshold int
	cooldown  time.Duration
	now       func() time.Time
}

// NewBreaker returns a closed breaker.
func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown, now: time.Now}
}

// Allow reports whether a call may go out now.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.now().Before(b.openUntil) {
		breakerState.Set(2)
		return false
	}
	if b.fails >= b.threshold {
		if b.probing {
			return false
		}
		b.probing = true
		breakerState.Set(1)
	}
	return true
}

// Done records the outcome of a call that Allow let through.
func (b *Breaker) Done(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
	if ok {
		b.fails = 0
		breakerState.Set(0)
		return
	}
	b.fails++
	if b.fails >= b.threshold {
		b.openUntil = b.now().Add(b.cooldown)
		breakerState.Set(2)
	}
}
