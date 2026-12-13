package emulator

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"ticketing/internal/payments"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

// pspComplete plays the payment provider: after the customer approves or declines on
// the bank page, it sends a signed webhook to the webhook service, as a real PSP would.
func (e *Emulator) pspComplete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OrderID  string `json:"order_id"`
		Approved bool   `json:"approved"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.OrderID == "" {
		httpx.Error(w, 400, "order_id required")
		return
	}
	ctx := r.Context() // joined to the bank page's traceparent by telemetry.Middleware
	ev := payments.Event{OrderID: req.OrderID, Result: "DECLINED", At: time.Now().UTC().Format(time.RFC3339Nano)}
	if req.Approved {
		ev.Result, ev.PSPRef = "AUTHORISED", "psp_"+httpx.NewID()[:12]
	}
	ids := map[string]string{"order_id": req.OrderID, "payment_event": ev.PSPRef}
	e.journey.RecAs(ctx, "mock-psp", map[bool]string{true: "bank approve", false: "bank decline"}[req.Approved], "http", "POST /psp/complete", "customer answer", ids, ev.Result, time.Time{})
	body, _ := json.Marshal(ev)
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		httpx.Error(w, 500, err.Error())
		return
	}
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set(payments.SignatureHeader, payments.Sign(e.cfg.WebhookSecret, body))
	telemetry.InjectHTTP(ctx, hr.Header)
	start := time.Now()
	resp, err := e.client.Do(hr)
	status := ""
	if resp != nil {
		status = "HTTP " + strconv.Itoa(resp.StatusCode)
	}
	e.journey.RecAs(ctx, "mock-psp", "webhook sent (signed)", "http", "POST "+hr.URL.Path, "HMAC-SHA256", ids, telemetry.Result(err, status), start)
	if err != nil {
		httpx.Error(w, 502, err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	httpx.WriteJSON(w, 200, map[string]any{"webhook_status": resp.StatusCode, "event": ev, "signature": payments.Sign(e.cfg.WebhookSecret, body)[:16] + "…"})
}

func (e *Emulator) setFloor(ctx context.Context, pods int) error {
	_, err := e.kube.HPA(ctx, e.cfg.Namespace, e.cfg.HPAName, map[string]any{"spec": map[string]any{"minReplicas": pods}})
	if err == nil {
		slog.Info("hpa floor", "min_replicas", pods)
	}
	return err
}

func (e *Emulator) getHPA(w http.ResponseWriter, r *http.Request) {
	h, err := e.kube.HPA(r.Context(), e.cfg.Namespace, e.cfg.HPAName, nil)
	if err != nil {
		httpx.Error(w, 502, err.Error())
		return
	}
	spec, _ := h["spec"].(map[string]any)
	status, _ := h["status"].(map[string]any)
	httpx.WriteJSON(w, 200, map[string]any{"min": spec["minReplicas"], "max": spec["maxReplicas"],
		"current": status["currentReplicas"], "desired": status["desiredReplicas"]})
}

func (e *Emulator) prewarm(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Pods int `json:"pods"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Pods < e.cfg.BaselinePods || req.Pods > e.cfg.MaxPrewarm {
		httpx.Error(w, 400, "pods must be "+strconv.Itoa(e.cfg.BaselinePods)+".."+strconv.Itoa(e.cfg.MaxPrewarm))
		return
	}
	if err := e.setFloor(r.Context(), req.Pods); err != nil {
		httpx.Error(w, 502, err.Error())
		return
	}
	httpx.WriteJSON(w, 200, map[string]int{"min_replicas": req.Pods})
}

// dropPlan: at T-lead raise the floor to Pods; at T-0 start the load; when the load
// ends, return the floor to the baseline (the HPA then scales down after its window).
type dropPlan struct {
	LeadSec int            `json:"lead_sec"`
	Pods    int            `json:"pods"`
	Load    map[string]any `json:"load"`
}

type dropState struct {
	Phase     string    `json:"phase"` // idle | waiting | prewarmed | load | done | cancelled | error
	Plan      dropPlan  `json:"plan"`
	Created   time.Time `json:"created"`
	PrewarmAt time.Time `json:"prewarm_at"`
	T0        time.Time `json:"t0"`
	EndAt     time.Time `json:"end_at"`
	Error     string    `json:"error,omitempty"`
}

type dropRunner struct {
	e      *Emulator
	mu     sync.Mutex
	st     dropState
	cancel context.CancelFunc
}

func newDropRunner(e *Emulator) *dropRunner { return &dropRunner{e: e, st: dropState{Phase: "idle"}} }

func (d *dropRunner) get(w http.ResponseWriter, _ *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	httpx.WriteJSON(w, 200, map[string]any{"state": d.st, "now": time.Now()})
}

func (d *dropRunner) set(f func(*dropState)) {
	d.mu.Lock()
	f(&d.st)
	d.mu.Unlock()
}

func (d *dropRunner) schedule(w http.ResponseWriter, r *http.Request) {
	var p dropPlan
	cfg := d.e.cfg
	if json.NewDecoder(r.Body).Decode(&p) != nil || p.LeadSec < 10 || p.LeadSec > 900 || p.Pods < cfg.BaselinePods || p.Pods > cfg.MaxPrewarm || p.Load == nil {
		httpx.Error(w, 400, "lead_sec 10..900, pods "+strconv.Itoa(cfg.BaselinePods)+".."+strconv.Itoa(cfg.MaxPrewarm)+" and a load profile are required")
		return
	}
	dur, _ := p.Load["duration_sec"].(float64)
	if dur <= 0 {
		dur = 120
	}
	d.mu.Lock()
	if d.cancel != nil {
		d.cancel()
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	d.cancel = cancel
	now := time.Now()
	// The floor goes up at once (T-lead = now) and the load starts at T-0.
	d.st = dropState{Phase: "waiting", Plan: p, Created: now, PrewarmAt: now, T0: now.Add(time.Duration(p.LeadSec) * time.Second)}
	d.st.EndAt = d.st.T0.Add(time.Duration(dur) * time.Second)
	st := d.st
	d.mu.Unlock()
	go d.run(ctx, st)
	httpx.WriteJSON(w, 202, st)
}

func (d *dropRunner) run(ctx context.Context, st dropState) {
	fail := func(err error) { d.set(func(s *dropState) { s.Phase, s.Error = "error", err.Error() }) }
	if err := d.e.setFloor(ctx, st.Plan.Pods); err != nil {
		fail(err)
		return
	}
	d.set(func(s *dropState) { s.Phase = "prewarmed" })
	select {
	case <-ctx.Done():
		return
	case <-time.After(time.Until(st.T0)):
	}
	b, _ := json.Marshal(st.Plan.Load)
	if err := d.e.post(ctx, d.e.cfg.LoadgenURL+"/start", b); err != nil {
		fail(err)
		return
	}
	d.set(func(s *dropState) { s.Phase = "load" })
	select {
	case <-ctx.Done():
		return
	case <-time.After(time.Until(st.EndAt)):
	}
	if err := d.e.setFloor(context.WithoutCancel(ctx), d.e.cfg.BaselinePods); err != nil {
		fail(err)
		return
	}
	d.set(func(s *dropState) { s.Phase = "done" })
}

func (d *dropRunner) stop(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	if d.cancel != nil {
		d.cancel()
		d.cancel = nil
	}
	d.st.Phase = "cancelled"
	d.mu.Unlock()
	_ = d.e.post(r.Context(), d.e.cfg.LoadgenURL+"/stop", nil)
	if err := d.e.setFloor(context.WithoutCancel(r.Context()), d.e.cfg.BaselinePods); err != nil {
		httpx.Error(w, 502, err.Error())
		return
	}
	httpx.WriteJSON(w, 200, map[string]string{"phase": "cancelled", "min_replicas": strconv.Itoa(d.e.cfg.BaselinePods)})
}

func (e *Emulator) post(ctx context.Context, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// outage stops a store for a while and brings it back: the chaos buttons for Kafka and
// PostgreSQL (each on a volume, so nothing is lost). Redis is paused by purchase-service.
type outage struct {
	mu    sync.Mutex
	until map[string]time.Time
}

// stoppable maps the route's name to a fixed deployment name: nothing from the request
// reaches the Kubernetes API path.
func stoppable(name string) string {
	switch name {
	case "kafka":
		return "kafka"
	case "postgres":
		return "postgres"
	}
	return ""
}

func (e *Emulator) stopStore(w http.ResponseWriter, r *http.Request) {
	name := stoppable(r.PathValue("name"))
	var req struct {
		Seconds int `json:"seconds"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if name == "" || req.Seconds < 5 || req.Seconds > 300 {
		httpx.Error(w, 400, "kafka or postgres, seconds 5..300")
		return
	}
	e.out.mu.Lock()
	busy := time.Now().Before(e.out.until[name])
	if !busy {
		e.out.until[name] = time.Now().Add(time.Duration(req.Seconds) * time.Second)
	}
	e.out.mu.Unlock()
	if busy {
		httpx.Error(w, 409, name+" is already stopped")
		return
	}
	if err := e.kube.Scale(r.Context(), e.cfg.Namespace, name, 0); err != nil {
		e.out.mu.Lock()
		delete(e.out.until, name)
		e.out.mu.Unlock()
		httpx.Error(w, 502, err.Error())
		return
	}
	slog.Warn("chaos: store stopped", "store", name, "seconds", req.Seconds)
	bg := context.WithoutCancel(r.Context()) // the restore outlives the request
	go func() {
		e.sleep(time.Duration(req.Seconds) * time.Second)
		for attempt := 1; attempt <= 10; attempt++ {
			ctx, cancel := context.WithTimeout(bg, 5*time.Second)
			err := e.kube.Scale(ctx, e.cfg.Namespace, name, 1)
			cancel()
			if err == nil {
				slog.Warn("chaos: store restored", "store", name)
				break
			}
			e.sleep(time.Second)
		}
		e.out.mu.Lock()
		delete(e.out.until, name)
		e.out.mu.Unlock()
	}()
	httpx.WriteJSON(w, 202, map[string]any{"stopped": name, "seconds": req.Seconds})
}

func (e *Emulator) outages(w http.ResponseWriter, _ *http.Request) {
	e.out.mu.Lock()
	defer e.out.mu.Unlock()
	out := map[string]int{}
	for n, t := range e.out.until {
		out[n] = int(time.Until(t).Seconds())
	}
	httpx.WriteJSON(w, 200, out)
}
