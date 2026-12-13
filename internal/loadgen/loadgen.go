// Package loadgen is the in-cluster load generator: an open model, requests start at
// the target rate whether or not earlier ones finished.
package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"ticketing/internal/platform/httpx"
)

// Profile is one load-test run.
type Profile struct {
	RPS         int     `json:"rps"`          // target requests per second at peak
	DurationSec int     `json:"duration_sec"` // total length
	RampSec     int     `json:"ramp_sec"`     // 0 → peak (a spike is a short ramp)
	ReadRatio   float64 `json:"read_ratio"`   // share of item reads (the brief's 50:1 read:write)
	JoinRatio   float64 `json:"join_ratio"`   // share of waiting-room joins
	PayRatio    float64 `json:"pay_ratio"`    // share of successful holds that go to checkout
	ActionRatio float64 `json:"action_ratio"` // share of checkouts paid by card OTP or UPI (customer action)
	Users       int     `json:"users"`        // distinct signed-in users (tokens from the demo route)
}

// DefaultProfile is used for fields a start request leaves out.
func DefaultProfile() Profile {
	return Profile{RPS: 1500, DurationSec: 180, RampSec: 20, ReadRatio: 0.7, JoinRatio: 0.05, PayRatio: 0.6, ActionRatio: 0.2, Users: 50000}
}

// Snapshot is the generator's view of the last second.
type Snapshot struct {
	T         float64          `json:"t"`
	Running   bool             `json:"running"`
	TargetRPS int              `json:"target_rps"` // the profile's rate at this second
	ActualRPS float64          `json:"actual_rps"` // requests started in the last second
	P50       float64          `json:"p50_ms"`     // client-side latency, as the buyer sees it
	P95       float64          `json:"p95_ms"`
	P99       float64          `json:"p99_ms"`
	ServerP99 float64          `json:"server_p99_ms"` // from Server-Timing: time inside the service
	Sent      int64            `json:"sent"`
	Counts    map[string]int64 `json:"counts"`
	// Throttled is the share of due requests the generator did not send because its own
	// in-flight cap was full: the generator, not the system, limited the rate.
	Throttled float64 `json:"throttled_pct"`
	// CheckoutGap is checkouts attempted minus checkouts accepted (202).
	CheckoutGap int64  `json:"checkout_gap"`
	Error       string `json:"error,omitempty"`
}

// Outcomes counted per request.
// client_saturated: due but not sent (the generator's cap); timeout: the 3 s client
// timeout fired, counted apart from error (any other failure or 5xx other than 503).
var Outcomes = []string{"read_ok", "join_ok", "held", "sold_out", "limit", "checkout_attempted", "checkout_ok",
	"shed_503", "timeout", "error", "client_saturated"}

// TokenSource returns n access tokens for load-test users.
type TokenSource func(ctx context.Context, n int) ([]string, error)

var (
	running = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "loadgen_running", Help: "1 while a load-test run is in progress (Grafana marks its start and end)."})
	targetRPS = promauto.NewGauge(prometheus.GaugeOpts{Name: "loadgen_target_rps", Help: "Peak rate of the current or last run."})
)

// Generator sends load to one target.
type Generator struct {
	ended    time.Time
	target   string
	event    string
	tokens   TokenSource
	users    []string
	client   *http.Client
	maxConc  int
	mu       sync.Mutex
	running  bool
	cancel   context.CancelFunc
	done     chan struct{}
	profile  Profile
	started  time.Time
	window   []time.Duration // client latencies since the last sample
	server   []time.Duration // server latencies (Server-Timing) since the last sample
	runErr   string
	last     Snapshot
	counts   map[string]*atomic.Int64
	sent     atomic.Int64
	prev     int64
	prevAt   time.Time
	history  []Snapshot
	tickRate time.Duration
}

// New returns a generator for target (event = the item on sale) with at most
// maxInFlight requests at once; tokens come from src.
func New(target, event string, src TokenSource, client *http.Client, maxInFlight int) *Generator {
	g := &Generator{target: target, event: event, tokens: src, client: client, maxConc: maxInFlight, counts: map[string]*atomic.Int64{},
		tickRate: 10 * time.Millisecond, done: closed()}
	for _, o := range Outcomes {
		g.counts[o] = &atomic.Int64{}
	}
	return g
}

func closed() chan struct{} { c := make(chan struct{}); close(c); return c }

// Register adds the generator's routes to mux and starts its background loops; it
// sends to target.
func Register(ctx context.Context, mux *http.ServeMux, target, event string, src TokenSource) *Generator {
	tr := &http.Transport{MaxIdleConns: 2000, MaxIdleConnsPerHost: 2000, IdleConnTimeout: 5 * time.Second}
	g := New(target, event, src, &http.Client{Timeout: 3 * time.Second, Transport: tr}, 4000)
	go func() {
		t := time.NewTicker(2 * time.Second) // drop idle keep-alives, so new pods behind the Service get traffic
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				tr.CloseIdleConnections()
			}
		}
	}()
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				g.Sample()
			}
		}
	}()
	mux.HandleFunc("POST /start", g.StartHandler)
	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, _ *http.Request) {
		g.Stop()
		httpx.WriteJSON(w, 200, map[string]bool{"stopped": true})
	})
	mux.HandleFunc("GET /status", g.StatusHandler)
	return g
}

// StartHandler starts a run from a JSON profile (missing fields take defaults).
func (g *Generator) StartHandler(w http.ResponseWriter, r *http.Request) {
	p := DefaultProfile()
	_ = json.NewDecoder(r.Body).Decode(&p)
	p.RPS = min(max(p.RPS, 1), 20000)
	p.DurationSec = min(max(p.DurationSec, 5), 3600)
	p.Users = min(max(p.Users, 1), 50000)
	g.Start(p)
	httpx.WriteJSON(w, 200, p)
}

// StatusHandler returns the last snapshot, the profile and the run's history.
func (g *Generator) StatusHandler(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := map[string]any{"now": g.last, "profile": g.profile, "history": g.history, "running": g.running}
	if !g.started.IsZero() {
		out["started_at"] = g.started.UTC()
	}
	if !g.ended.IsZero() {
		out["ended_at"] = g.ended.UTC()
	}
	httpx.WriteJSON(w, 200, out)
}

// Done is closed when the current run ends.
func (g *Generator) Done() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.done
}

// Start begins a run, stopping any run in progress.
func (g *Generator) Start(p Profile) {
	g.Stop()
	<-g.Done()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(p.DurationSec)*time.Second)
	done := make(chan struct{})
	g.mu.Lock()
	g.running, g.cancel, g.profile, g.started, g.history, g.done = true, cancel, p, time.Now(), nil, done
	for _, c := range g.counts {
		c.Store(0)
	}
	g.sent.Store(0)
	g.prev, g.prevAt, g.runErr = 0, time.Now(), ""
	g.mu.Unlock()
	go g.run(ctx, p, done)
}

// HTTPTokenSource asks the auth service's demo-only route for tokens.
func HTTPTokenSource(client *http.Client, authURL, adminToken string) TokenSource {
	return func(ctx context.Context, n int) ([]string, error) {
		b, _ := json.Marshal(map[string]any{"prefix": "loadtest", "count": n})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, authURL+"/v1/admin/demo-tokens", bytes.NewReader(b))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Admin-Token", adminToken)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("demo tokens: HTTP %d", resp.StatusCode)
		}
		var out struct {
			Tokens []string `json:"tokens"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return nil, err
		}
		return out.Tokens, nil
	}
}

func (g *Generator) run(ctx context.Context, p Profile, done chan struct{}) {
	var wg sync.WaitGroup
	tokens, err := g.tokens(ctx, p.Users)
	if err != nil || len(tokens) == 0 {
		g.mu.Lock()
		g.running, g.runErr = false, fmt.Sprintf("no tokens: %v", err)
		g.mu.Unlock()
		close(done)
		return
	}
	g.mu.Lock()
	g.users = tokens
	g.started = time.Now() // the ramp starts once the tokens are in
	g.ended = time.Time{}
	g.mu.Unlock()
	running.Set(1)
	targetRPS.Set(float64(p.RPS))
	defer func() {
		wg.Wait()
		g.mu.Lock()
		g.running, g.ended = false, time.Now()
		g.mu.Unlock()
		running.Set(0)
		close(done)
	}()
	sem := make(chan struct{}, g.maxConc) // cap on requests in flight from this generator
	tick := time.NewTicker(g.tickRate)
	defer tick.Stop()
	carry, perTick := 0.0, float64(time.Second/g.tickRate)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		rate := Rate(p, time.Since(g.startedAt()))
		carry += rate / perTick
		n := int(carry)
		carry -= float64(n)
		for range n {
			select {
			case sem <- struct{}{}:
				g.sent.Add(1)
				wg.Add(1)
				go func() { defer func() { <-sem; wg.Done() }(); g.oneUser(ctx, p) }()
			default:
				g.counts["client_saturated"].Add(1)
			}
		}
	}
}

// Rate is the target rate at elapsed time: a linear ramp from 5% to the peak.
func Rate(p Profile, elapsed time.Duration) float64 {
	el := elapsed.Seconds()
	if p.RampSec > 0 && el < float64(p.RampSec) {
		return float64(p.RPS) * max(0.05, el/float64(p.RampSec))
	}
	return float64(p.RPS)
}

func (g *Generator) startedAt() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.started
}

// Stop ends the current run.
func (g *Generator) Stop() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cancel != nil {
		g.cancel()
	}
}

// oneUser issues one request as a signed-in user (and, after a successful hold, maybe
// a checkout).
func (g *Generator) oneUser(ctx context.Context, p Profile) {
	g.mu.Lock()
	token := g.users[rand.IntN(len(g.users))]
	g.mu.Unlock()
	base := "/v1/events/" + g.event
	r := rand.Float64()
	switch {
	case r < p.ReadRatio:
		if code, _ := g.do(ctx, "GET", base+"/availability", "", nil); code == 200 {
			g.counts["read_ok"].Add(1)
		}
	case r < p.ReadRatio+p.JoinRatio:
		if code, _ := g.do(ctx, "POST", base+"/queue-entries", token, nil); code == 201 {
			g.counts["join_ok"].Add(1)
		}
	default:
		code, body := g.do(ctx, "POST", base+"/holds", token, map[string]any{"qty": 1})
		switch {
		case code == 201:
			g.counts["held"].Add(1)
			if rand.Float64() < p.PayRatio {
				var h struct {
					HoldID string `json:"hold_id"`
				}
				_ = json.Unmarshal(body, &h)
				method := "card"
				if rand.Float64() < p.ActionRatio {
					method = []string{"card_otp", "upi"}[rand.IntN(2)]
				}
				g.counts["checkout_attempted"].Add(1)
				if c, _ := g.do(ctx, "POST", "/v1/orders", token, map[string]any{"hold_id": h.HoldID, "payment_method": method}); c == 202 {
					g.counts["checkout_ok"].Add(1)
				}
			}
		case code == 409 && bytes.Contains(body, []byte("SOLD_OUT")):
			g.counts["sold_out"].Add(1)
		case code == 409:
			g.counts["limit"].Add(1)
		}
	}
}

func (g *Generator) do(ctx context.Context, method, path, token string, body any) (int, []byte) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, g.target+path, rd)
	if err != nil {
		g.counts["error"].Add(1)
		return 0, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	start := time.Now()
	resp, err := g.client.Do(req)
	lat := time.Since(start)
	if err != nil {
		var ne net.Error
		switch {
		case ctx.Err() != nil: // the run ended
		case errors.As(err, &ne) && ne.Timeout():
			g.counts["timeout"].Add(1)
		default:
			g.counts["error"].Add(1)
		}
		return 0, nil
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	g.mu.Lock()
	g.window = append(g.window, lat)
	if st, ok := serverTiming(resp.Header.Get("Server-Timing")); ok {
		g.server = append(g.server, st)
	}
	g.mu.Unlock()
	switch {
	case resp.StatusCode == 503:
		g.counts["shed_503"].Add(1)
	case resp.StatusCode >= 500:
		g.counts["error"].Add(1)
	}
	return resp.StatusCode, b
}

// serverTiming reads "app;dur=12.3" (milliseconds).
func serverTiming(h string) (time.Duration, bool) {
	_, v, ok := strings.Cut(h, "dur=")
	if !ok {
		return 0, false
	}
	ms, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, false
	}
	return time.Duration(ms * float64(time.Millisecond)), true
}

// Percentile returns the p-quantile (0..1) of sorted latencies in milliseconds.
func Percentile(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[int(float64(len(sorted)-1)*p)].Microseconds()) / 1000
}

// Sample turns the raw counters into a snapshot (and keeps a short history).
func (g *Generator) Sample() Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	w, sv := g.window, g.server
	g.window, g.server = nil, nil
	slices.Sort(w)
	slices.Sort(sv)
	sent := g.sent.Load()
	dt := max(time.Since(g.prevAt).Seconds(), 1e-3)
	s := Snapshot{T: time.Since(g.started).Seconds(), Running: g.running, Sent: sent, ActualRPS: float64(sent-g.prev) / dt,
		P50: Percentile(w, .5), P95: Percentile(w, .95), P99: Percentile(w, .99), ServerP99: Percentile(sv, .99),
		Counts: map[string]int64{}, Error: g.runErr}
	if g.running {
		s.TargetRPS = int(Rate(g.profile, time.Since(g.started)))
	}
	for k, c := range g.counts {
		s.Counts[k] = c.Load()
	}
	if due := sent + s.Counts["client_saturated"]; due > 0 {
		s.Throttled = math.Round(1000*float64(s.Counts["client_saturated"])/float64(due)) / 10
	}
	s.CheckoutGap = s.Counts["checkout_attempted"] - s.Counts["checkout_ok"]
	g.prev, g.prevAt, g.last = sent, time.Now(), s
	if g.running {
		g.history = append(g.history, s)
		if len(g.history) > 600 {
			g.history = g.history[1:]
		}
	}
	return s
}
