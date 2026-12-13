package payments

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"ticketing/internal/platform/config"
	"ticketing/internal/platform/retry"
	"ticketing/internal/platform/telemetry"
)

// Errors returned by the PSP client.
var (
	ErrDeclined       = errors.New("PSP_DECLINED")
	ErrPSPUnavailable = errors.New("PSP_UNAVAILABLE") // no payment was made: safe to release the hold
	ErrUnknown        = errors.New("PSP_UNKNOWN")     // the call timed out: money may have moved
)

// ChaosKey is the Redis hash with the mock PSP's chaos settings (set from the emulator).
// Fields: timeout_before_charge_rate, timeout_after_charge_rate, latency_ms.
const ChaosKey = "chaos:psp"

// LedgerPrefix keys the mock PSP's own record of payments, one hash per idempotency key.
const LedgerPrefix = "psp:payment:"

// Payment states the status query returns.
const (
	Paid      = "PAID"
	Declined  = "DECLINED"
	NoPayment = "NO_PAYMENT"
)

var pspCalls = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "psp_calls_total", Help: "PSP calls by operation and result."}, []string{"op", "result"})

// Event is the body of a PSP webhook and the record on payment.events.
type Event struct {
	OrderID string `json:"order_id"`
	Result  string `json:"result"` // AUTHORISED | DECLINED | EXPIRED | NO_PAYMENT
	PSPRef  string `json:"psp_ref,omitempty"`
	At      string `json:"at"`
}

// Chaos are the mock PSP's fault settings.
type Chaos struct {
	TimeoutBeforeCharge float64       // share of calls that hang before anything is recorded
	TimeoutAfterCharge  float64       // share of charges recorded, then the reply is lost
	Latency             time.Duration // typical latency
	DeclineRate         float64       // share of charges the card issuer declines
}

// MockPSP simulates a payment provider. Its ledger lives in Redis (the provider's own
// database), keyed by idempotency key: a repeated charge returns the first result and
// never charges twice. Chaos settings are re-read every 2 s.
type MockPSP struct {
	rdb     *redis.Client
	br      *Breaker
	journey *telemetry.Journey
	timeout time.Duration
	sleep   func(time.Duration)
	rand    func() float64

	mu       sync.Mutex
	chaos    Chaos
	loadedAt time.Time
}

// NewMockPSP returns the mock PSP client.
func NewMockPSP(rdb *redis.Client, journey *telemetry.Journey) *MockPSP {
	return &MockPSP{rdb: rdb, br: NewBreaker(5, 5*time.Second), journey: journey, timeout: 400 * time.Millisecond,
		sleep: time.Sleep, rand: rand.Float64}
}

// Settings returns the current chaos settings.
func (p *MockPSP) Settings(ctx context.Context) Chaos {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.loadedAt) > 2*time.Second {
		c := Chaos{TimeoutBeforeCharge: config.Float("PSP_TIMEOUT_BEFORE_CHARGE_RATE", 0.02),
			TimeoutAfterCharge: config.Float("PSP_TIMEOUT_AFTER_CHARGE_RATE", 0),
			Latency:            time.Duration(config.Int("PSP_LATENCY_MS", 60)) * time.Millisecond, DeclineRate: 0.03}
		if m, err := p.rdb.HGetAll(ctx, ChaosKey).Result(); err == nil {
			if v, err := strconv.ParseFloat(m["timeout_before_charge_rate"], 64); err == nil {
				c.TimeoutBeforeCharge = v
			}
			if v, err := strconv.ParseFloat(m["timeout_after_charge_rate"], 64); err == nil {
				c.TimeoutAfterCharge = v
			}
			if v, err := strconv.Atoi(m["latency_ms"]); err == nil && v > 0 {
				c.Latency = time.Duration(v) * time.Millisecond
			}
		}
		p.chaos, p.loadedAt = c, time.Now()
	}
	return p.chaos
}

// Charge is a frictionless card payment, one call. Returns the PSP reference, or
// ErrDeclined, ErrPSPUnavailable (breaker open: nothing sent) or ErrUnknown (timeout).
func (p *MockPSP) Charge(ctx context.Context, key string) (string, error) {
	if !p.br.Allow() {
		pspCalls.WithLabelValues("charge", "breaker_open").Inc()
		p.journey.RecAs(ctx, "mock PSP", "charge", "http", "PSP charge", "call", map[string]string{"idempotency_key": key}, "breaker open: not sent", time.Time{})
		return "", ErrPSPUnavailable
	}
	start := time.Now()
	c := p.Settings(ctx)
	r := p.rand()
	var res string
	var err error
	switch {
	case r < c.TimeoutBeforeCharge:
		err = p.hang(ctx) // nothing recorded
	case r < c.TimeoutBeforeCharge+c.TimeoutAfterCharge:
		if _, err = p.record(ctx, key, c); err == nil {
			err = p.hang(ctx) // charged, reply lost
		}
	default:
		if res, err = p.record(ctx, key, c); err == nil {
			p.sleep(c.Latency)
		}
	}
	telemetry.Observe("psp", "charge", start, err)
	p.br.Done(err == nil)
	ids := map[string]string{"idempotency_key": key}
	switch {
	case err != nil:
		pspCalls.WithLabelValues("charge", "timeout").Inc()
		p.journey.RecAs(ctx, "mock PSP", "charge", "http", "PSP charge", "call", ids, "timeout: outcome unknown", start)
		return "", ErrUnknown
	case res == Declined:
		pspCalls.WithLabelValues("charge", "declined").Inc()
		p.journey.RecAs(ctx, "mock PSP", "charge", "http", "PSP charge", "call", ids, "declined", start)
		return "", ErrDeclined
	}
	pspCalls.WithLabelValues("charge", "ok").Inc()
	p.journey.RecAs(ctx, "mock PSP", "charge", "http", "PSP charge", "call", ids, "authorised", start)
	return "psp_" + key, nil
}

// Status asks the PSP what happened to the payment with this idempotency key: Paid,
// Declined or NoPayment. Up to 3 tries with jittered backoff; ErrUnknown if none
// answers. A status query moves no money, so it is retried even with the breaker open.
func (p *MockPSP) Status(ctx context.Context, key string) (string, error) {
	c := p.Settings(ctx)
	for attempt := 1; attempt <= 3; attempt++ {
		start := time.Now()
		var res string
		var err error
		if p.rand() < c.TimeoutBeforeCharge { // the PSP is unreachable for this call too
			err = p.hang(ctx)
		} else {
			res, err = p.rdb.HGet(ctx, LedgerPrefix+key, "result").Result()
			if errors.Is(err, redis.Nil) {
				res, err = NoPayment, nil
			}
		}
		telemetry.Observe("psp", "status", start, err)
		if err == nil {
			pspCalls.WithLabelValues("status", res).Inc()
			p.journey.RecAs(ctx, "mock PSP", "status query", "http", "PSP status", "query #"+strconv.Itoa(attempt),
				map[string]string{"idempotency_key": key}, res, start)
			return res, nil
		}
		pspCalls.WithLabelValues("status", "timeout").Inc()
		p.sleep(retry.Backoff(attempt, 50*time.Millisecond, 500*time.Millisecond))
	}
	return "", ErrUnknown
}

// Start begins a customer-action payment (card OTP, UPI); the bank decides later and
// the result comes by webhook. Nothing is charged here, so a failed start is safe to
// fail and release.
func (p *MockPSP) Start(ctx context.Context, key string) error {
	if !p.br.Allow() {
		pspCalls.WithLabelValues("start", "breaker_open").Inc()
		return ErrPSPUnavailable
	}
	start := time.Now()
	c := p.Settings(ctx)
	var err error
	if p.rand() < c.TimeoutBeforeCharge {
		err = p.hang(ctx)
	} else {
		p.sleep(c.Latency)
	}
	telemetry.Observe("psp", "start_payment", start, err)
	p.br.Done(err == nil)
	res := map[bool]string{true: "customer action required", false: "timeout: no payment started"}[err == nil]
	p.journey.RecAs(ctx, "mock PSP", "start payment", "http", "PSP start", "call", map[string]string{"idempotency_key": key}, res, start)
	if err != nil {
		pspCalls.WithLabelValues("start", "timeout").Inc()
		return ErrPSPUnavailable
	}
	pspCalls.WithLabelValues("start", "ok").Inc()
	return nil
}

// record charges once per key: a repeat returns the first result.
func (p *MockPSP) record(ctx context.Context, key string, c Chaos) (string, error) {
	res := Paid
	if p.rand() < c.DeclineRate {
		res = Declined
	}
	k := LedgerPrefix + key
	set, err := p.rdb.HSetNX(ctx, k, "result", res).Result()
	if err != nil {
		return "", err
	}
	if !set {
		return p.rdb.HGet(ctx, k, "result").Result()
	}
	p.rdb.HSet(ctx, k, "at", time.Now().UnixMilli())
	if res == Paid {
		p.rdb.HIncrBy(ctx, k, "charges", 1)
	}
	return res, nil
}

// hang waits out the client's timeout, as a call to an unresponsive provider does.
func (p *MockPSP) hang(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	<-ctx.Done()
	return ctx.Err()
}

// ClearLedger deletes the mock PSP's payment record (a sale reset starts a new sale, so
// reconciliation must not compare it with orders that no longer exist).
func ClearLedger(ctx context.Context, rdb *redis.Client) error {
	it := rdb.Scan(ctx, 0, LedgerPrefix+"*", 1000).Iterator()
	for key := range it.Vals(ctx) {
		if err := rdb.Del(ctx, key).Err(); err != nil {
			return err
		}
	}
	return it.Err()
}
