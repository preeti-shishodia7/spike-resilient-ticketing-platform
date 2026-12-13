// Package emulator is the local, development-only UI: buyer journey, load test,
// scheduled drop with pre-warm, PSP chaos, dead letters, and the mock PSP bank page.
package emulator

import (
	"embed"
	"io/fs"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"ticketing/internal/platform/telemetry"
)

//go:embed web
var webFS embed.FS

// Config holds the emulator's upstreams and settings.
type Config struct {
	APIURL        string // purchase service
	AuthURL       string // auth service
	AdminToken    string // sent on operator routes (/v1/admin/*) only; the browser never sees it
	TurnstileKey  string // secret the Turnstile stand-in expects from the auth service
	WebhookURL    string // webhook service, where the mock PSP posts results
	LoadgenURL    string
	PromURL       string
	TempoURL      string // trace store the journey view reads
	WebhookSecret string // HMAC key the mock PSP signs webhooks with
	HPAName       string
	Namespace     string
	BaselinePods  int
	MaxPrewarm    int
}

// Emulator serves the UI and proxies to in-cluster services, so the browser needs one
// port-forward and its API calls spread over every pod.
type Emulator struct {
	cfg     Config
	kube    *Kube
	journey *telemetry.Journey
	drop    *dropRunner
	client  *http.Client
	out     outage
	sleep   func(time.Duration)
}

// New returns the emulator.
func New(cfg Config, kube *Kube, journey *telemetry.Journey) *Emulator {
	e := &Emulator{cfg: cfg, kube: kube, journey: journey, client: &http.Client{},
		out: outage{until: map[string]time.Time{}}, sleep: time.Sleep}
	e.drop = newDropRunner(e)
	return e
}

// Register adds every emulator route to mux.
func (e *Emulator) Register(mux *http.ServeMux) error {
	apiURL, err := url.Parse(e.cfg.APIURL)
	if err != nil {
		return err
	}
	authURL, err := url.Parse(e.cfg.AuthURL)
	if err != nil {
		return err
	}
	// /v1/* keeps its prefix. Sign-up, sign-in and refresh go to the auth service.
	mux.Handle("/v1/", httputil.NewSingleHostReverseProxy(apiURL))
	auth := httputil.NewSingleHostReverseProxy(authURL)
	mux.Handle("/v1/users", auth)
	mux.Handle("/v1/sessions", auth)
	mux.Handle("/v1/sessions/", auth)
	admin := httputil.NewSingleHostReverseProxy(apiURL)
	mux.Handle("/v1/admin/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-Admin-Token", e.cfg.AdminToken)
		admin.ServeHTTP(w, r)
	}))
	mux.HandleFunc("POST /turnstile/v0/siteverify", e.turnstile)
	for prefix, target := range map[string]string{"/loadgen": e.cfg.LoadgenURL, "/prom": e.cfg.PromURL, "/tempo": e.cfg.TempoURL} {
		u, err := url.Parse(target)
		if err != nil {
			return err
		}
		mux.Handle(prefix+"/", http.StripPrefix(prefix, httputil.NewSingleHostReverseProxy(u)))
	}
	mux.Handle("POST /psp/complete", telemetry.Middleware(http.HandlerFunc(e.pspComplete)))
	mux.HandleFunc("GET /ops/hpa", e.getHPA)
	mux.HandleFunc("GET /ops/drop-summary", e.dropSummary)
	mux.HandleFunc("POST /ops/stop/{name}", e.stopStore)
	mux.HandleFunc("GET /ops/stop", e.outages)
	mux.HandleFunc("POST /ops/prewarm", e.prewarm)
	mux.HandleFunc("GET /ops/schedule", e.drop.get)
	mux.HandleFunc("POST /ops/schedule", e.drop.schedule)
	mux.HandleFunc("DELETE /ops/schedule", e.drop.stop)
	// The demo bank page: one static page; the order id is read from the path.
	mux.HandleFunc("GET /bank/{order}", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, webFS, "web/bank.html")
	})
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		return err
	}
	mux.Handle("/", http.FileServerFS(sub))
	return nil
}

// turnstile stands in for Cloudflare's siteverify: success only for the token
// "demo-pass" sent with the configured secret.
func (e *Emulator) turnstile(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	ok := e.cfg.TurnstileKey != "" && r.PostForm.Get("secret") == e.cfg.TurnstileKey && r.PostForm.Get("response") == "demo-pass"
	w.Header().Set("Content-Type", "application/json")
	if ok {
		_, _ = w.Write([]byte(`{"success":true}`))
		return
	}
	_, _ = w.Write([]byte(`{"success":false,"error-codes":["invalid-input-response"]}`))
}
