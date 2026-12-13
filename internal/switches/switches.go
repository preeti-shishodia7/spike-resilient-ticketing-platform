// Package switches holds the kill switches (docs/04 §4.7): flags in Redis that take
// effect within a second, need no deploy, and are exported as metrics.
package switches

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"

	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

// The switches.
const (
	SalePause     = "sale.pause"     // reserve answers "sale paused"; holds and payments continue
	CheckoutPause = "checkout.pause" // no new payment starts; payment deadlines are not enforced
	DropMode      = "drop.mode"      // a planned drop is on: spike alerts are silenced, never correctness ones
)

// Names lists every switch.
var Names = []string{SalePause, CheckoutPause, DropMode}

// Key is the Redis hash of switch states.
const Key = "switches"

var gauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "kill_switch", Help: "1 while the switch is on."}, []string{"name"})

// Store reads switches from Redis, cached for a second (the read is on hot paths).
type Store struct {
	rdb *redis.Client
	ttl time.Duration

	mu    sync.Mutex
	state map[string]bool
	at    time.Time
}

// New returns the store.
func New(rdb *redis.Client) *Store {
	return &Store{rdb: rdb, ttl: time.Second, state: map[string]bool{}}
}

// On reports whether the switch is on. If Redis cannot be read, the last known state stays.
func (s *Store) On(ctx context.Context, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.at) > s.ttl {
		if m, err := s.rdb.HGetAll(ctx, Key).Result(); err == nil {
			for _, n := range Names {
				s.state[n] = m[n] == "1"
				gauge.WithLabelValues(n).Set(map[bool]float64{true: 1}[s.state[n]])
			}
			s.at = time.Now()
		}
	}
	return s.state[name]
}

// Set turns a switch on or off.
func (s *Store) Set(ctx context.Context, name string, on bool) error {
	err := s.rdb.HSet(ctx, Key, name, map[bool]string{true: "1", false: "0"}[on]).Err()
	s.mu.Lock()
	s.at = time.Time{} // re-read on next use
	s.mu.Unlock()
	return err
}

// RunGauges keeps the kill_switch gauge current.
func (s *Store) RunGauges(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.On(ctx, SalePause)
		}
	}
}

// Handler serves GET (all states) and POST {name, on} on the operator route.
func (s *Store) Handler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var req struct {
			Name string `json:"name"`
			On   bool   `json:"on"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !slices.Contains(Names, req.Name) {
			httpx.Error(w, 400, "name: sale.pause, checkout.pause or drop.mode")
			return
		}
		ctx, span := telemetry.Span(r.Context(), "switch "+req.Name, attribute.String("ticketing.switch", req.Name), attribute.Bool("ticketing.switch.on", req.On))
		defer span.End()
		if err := s.Set(ctx, req.Name, req.On); err != nil {
			httpx.Error(w, 503, "SWITCHES_UNAVAILABLE")
			return
		}
		slog.WarnContext(ctx, "switch changed", "name", req.Name, "on", req.On) // the audit trail, in the reference implementation
	}
	out := map[string]bool{}
	for _, n := range Names {
		out[n] = s.On(r.Context(), n)
	}
	httpx.WriteJSON(w, 200, out)
}
