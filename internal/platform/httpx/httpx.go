// Package httpx holds HTTP helpers shared by the services: JSON replies, ids,
// RED metrics, per-pool concurrency limits (bulkheads) and graceful serving.
package httpx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"go.opentelemetry.io/otel/trace"

	"ticketing/internal/platform/config"
	"ticketing/internal/platform/telemetry"
)

var (
	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total", Help: "HTTP requests by route and status code."}, []string{"route", "code"})
	httpLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds", Help: "HTTP latency by route.",
		Buckets: telemetry.LatencyBuckets()}, []string{"route"})
	inflight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "http_inflight_requests", Help: "Requests being served by this pod."})
	poolInflight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "http_pool_inflight_requests", Help: "Requests in progress per request pool."}, []string{"pool"})
	shed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "load_shed_total", Help: "Requests refused with 503 because their pool was at its limit."}, []string{"pool"})
)

// WriteJSON writes v as a JSON reply with the given status code.
func WriteJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Error writes {"error": msg}.
func Error(w http.ResponseWriter, code int, msg string) {
	WriteJSON(w, code, map[string]string{"error": msg})
}

// NewID returns 20 random hex characters.
func NewID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type statusRecorder struct {
	http.ResponseWriter
	code   int
	start  time.Time
	header bool
}

// WriteHeader records the status and adds Server-Timing (time spent in this service),
// so a client can tell its own latency from the server's.
func (r *statusRecorder) WriteHeader(c int) {
	if r.header {
		return
	}
	r.code, r.header = c, true
	r.Header().Set("Server-Timing", "app;dur="+strconv.FormatFloat(float64(time.Since(r.start).Microseconds())/1000, 'f', 1, 64))
	r.ResponseWriter.WriteHeader(c)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.ResponseWriter.Write(b)
}

// Flush lets streaming handlers flush through the recorder.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func skip(path string) bool { return path == "/metrics" || path == "/healthz" || path == "/readyz" }

// Instrument records RED metrics for every request except probes and metrics.
func Instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if skip(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		inflight.Inc()
		defer inflight.Dec()
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: 200, start: start}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		if rec.code == http.StatusServiceUnavailable && r.Header.Get("X-Shed") != "" {
			route = "shed"
		}
		httpRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		// An exemplar links a latency bucket to a kept trace (Grafana: click through to Tempo).
		obs := httpLatency.WithLabelValues(route)
		if sc := trace.SpanContextFromContext(r.Context()); sc.IsSampled() {
			obs.(prometheus.ExemplarObserver).ObserveWithExemplar(time.Since(start).Seconds(), prometheus.Labels{"trace_id": sc.TraceID().String()})
		} else {
			obs.Observe(time.Since(start).Seconds())
		}
	})
}

// Pool is a bulkhead: at most n requests of this pool run at once on this pod.
// The next one gets a fast 503 with Retry-After, which beats a slow timeout for everyone.
type Pool struct {
	name string
	sem  chan struct{}
}

// NewPool returns a pool with the given concurrency limit.
func NewPool(name string, n int) *Pool {
	shed.WithLabelValues(name).Add(0)
	poolInflight.WithLabelValues(name).Set(0) // the series exists before the first request: the HPA reads it
	return &Pool{name: name, sem: make(chan struct{}, max(n, 1))}
}

// Wrap limits h to the pool.
func (p *Pool) Wrap(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case p.sem <- struct{}{}:
			defer func() { <-p.sem }()
		default:
			shed.WithLabelValues(p.name).Inc()
			r.Header.Set("X-Shed", p.name)
			w.Header().Set("Retry-After", "1")
			Error(w, http.StatusServiceUnavailable, "OVERLOADED")
			return
		}
		g := poolInflight.WithLabelValues(p.name)
		g.Inc()
		defer g.Dec()
		h(w, r)
	}
}

// NewMux returns a mux with /metrics and /healthz.
func NewMux() *http.ServeMux {
	mux := http.NewServeMux()
	// OpenMetrics, so exemplars reach Prometheus.
	mux.Handle("GET /metrics", promhttp.HandlerFor(prometheus.DefaultGatherer, promhttp.HandlerOpts{EnableOpenMetrics: true}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

// Ready adds GET /readyz answering 200 only while ready() is true. Serve answers it
// with 503 itself once shutdown starts.
func Ready(mux *http.ServeMux, ready func() bool) {
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
}

// Drain is the shutdown timing of an HTTP server.
type Drain struct {
	Delay   time.Duration // not ready but still serving, so Kubernetes takes the pod out of its endpoints
	Timeout time.Duration // how long in-flight requests get to finish

	wait     func(time.Duration) // tests inject the delay
	listener net.Listener        // tests listen on a random port
}

// DrainFromEnv reads SHUTDOWN_DELAY_SEC (default 5) and SHUTDOWN_DRAIN_SEC (default 10).
func DrainFromEnv() Drain {
	return Drain{Delay: config.Seconds("SHUTDOWN_DELAY_SEC", 5*time.Second), Timeout: config.Seconds("SHUTDOWN_DRAIN_SEC", 10*time.Second)}
}

// SignalClock returns a func giving the time sig ended (zero before), for step timings.
func SignalClock(sig context.Context) func() time.Time {
	var at atomic.Int64
	context.AfterFunc(sig, func() { at.Store(time.Now().UnixNano()) })
	return func() time.Time { return time.Unix(0, at.Load()) }
}

// Step logs one shutdown step with the time since shutdown began.
func Step(start time.Time, step string) {
	slog.Info("shutdown", "step", step, "after_ms", time.Since(start).Milliseconds())
}

// Serve serves until sig ends, then shuts down in order and returns once drained:
//  1. /readyz answers 503 at once; every other route keeps answering; keep-alives end;
//  2. it waits d.Delay, so the pod leaves the Service's endpoints before it stops listening;
//  3. it stops accepting and lets in-flight requests finish for up to d.Timeout.
//
// Request contexts are not derived from sig: the signal cancels no request. The caller
// closes its clients only after Serve returns.
func Serve(sig context.Context, addr string, h http.Handler, d Drain) error {
	var draining atomic.Bool
	srv := &http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/readyz" && draining.Load() {
				http.Error(w, "shutting down", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		})}
	ln := d.listener
	if ln == nil {
		var err error
		if ln, err = (&net.ListenConfig{}).Listen(sig, "tcp", addr); err != nil {
			return err
		}
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	slog.Info("listening", "addr", ln.Addr().String())
	select {
	case err := <-served:
		return err
	case <-sig.Done():
	}
	start := time.Now()
	draining.Store(true)
	srv.SetKeepAlivesEnabled(false) // clients reconnect through the Service, to other pods
	Step(start, "not ready: /readyz 503, still serving")
	wait := d.wait
	if wait == nil {
		wait = time.Sleep
	}
	wait(d.Delay)
	Step(start, "endpoint delay over: draining in-flight requests")
	ctx, cancel := context.WithTimeout(context.WithoutCancel(sig), d.Timeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		Step(start, "drain timeout: closing remaining connections")
		_ = srv.Close()
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	Step(start, "drained: server stopped")
	return nil
}

// Gate answers 503 STARTING until ready() is true.
func Gate(ready func() bool, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !ready() {
			Error(w, http.StatusServiceUnavailable, "STARTING")
			return
		}
		h(w, r)
	}
}
