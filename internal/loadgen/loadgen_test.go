package loadgen

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeAPI answers like the purchase service: reads 200, joins 201, holds alternate
// between 201, sold out and limit, checkouts 202; every 10th request is shed.
func fakeAPI() *httptest.Server {
	var n atomic.Int64
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := n.Add(1)
		switch {
		case i%10 == 0:
			w.WriteHeader(503)
		case r.Method == "GET":
			w.WriteHeader(200)
		case r.Header.Get("Authorization") != "Bearer t1" && !strings.HasSuffix(r.URL.Path, "/availability"):
			w.WriteHeader(401)
		case strings.HasSuffix(r.URL.Path, "/queue-entries"):
			w.WriteHeader(201)
		case r.URL.Path == "/v1/orders":
			w.Header().Set("Server-Timing", "app;dur=4.5")
			w.WriteHeader(202)
		case i%3 == 0:
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"error":"SOLD_OUT"}`))
		case i%3 == 1:
			w.WriteHeader(409)
			_, _ = w.Write([]byte(`{"error":"LIMIT_REACHED"}`))
		default:
			w.WriteHeader(201)
			_, _ = w.Write([]byte(`{"hold_id":"h-1"}`))
		}
	}))
}

func TestRate(t *testing.T) {
	p := Profile{RPS: 1000, RampSec: 10}
	tests := []struct {
		at   time.Duration
		want float64
	}{{0, 50}, {5 * time.Second, 500}, {10 * time.Second, 1000}, {time.Hour, 1000}}
	for _, tt := range tests {
		if got := Rate(p, tt.at); got != tt.want {
			t.Errorf("Rate at %v = %v, want %v", tt.at, got, tt.want)
		}
	}
}

func TestPercentile(t *testing.T) {
	ms := []time.Duration{time.Millisecond, 2 * time.Millisecond, 10 * time.Millisecond}
	if Percentile(nil, .5) != 0 || Percentile(ms, .5) != 2 || Percentile(ms, 1) != 10 {
		t.Fatal("percentile")
	}
}

func TestRunCountsOutcomes(t *testing.T) {
	srv := fakeAPI()
	defer srv.Close()
	g := New(srv.URL, "item", oneToken, srv.Client(), 1)
	g.tickRate = time.Millisecond
	mux := http.NewServeMux()
	mux.HandleFunc("POST /start", g.StartHandler)
	mux.HandleFunc("GET /status", g.StatusHandler)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", "/start", strings.NewReader(`{"rps":5000,"duration_sec":5,"read_ratio":0.3,"join_ratio":0.2,"pay_ratio":1,"users":10}`)))
	if rec.Code != 200 {
		t.Fatalf("start %d", rec.Code)
	}
	for g.Sample().Sent < 300 {
		if g.Sample().Counts["client_saturated"] < 0 {
			t.Fatal("impossible")
		}
	}
	g.Stop()
	<-g.Done()
	s := g.Sample()
	if s.CheckoutGap != s.Counts["checkout_attempted"]-s.Counts["checkout_ok"] || s.Counts["checkout_attempted"] == 0 {
		t.Errorf("checkout gap %d", s.CheckoutGap)
	}
	for _, k := range []string{"read_ok", "join_ok", "held", "sold_out", "limit", "checkout_ok", "shed_503"} {
		if s.Counts[k] == 0 {
			t.Errorf("no %s in %v", k, s.Counts)
		}
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	var st struct{ Profile Profile }
	if json.Unmarshal(rec.Body.Bytes(), &st) != nil || st.Profile.RPS != 5000 {
		t.Fatalf("status %s", rec.Body)
	}
}

func TestErrorsAreCounted(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-block
		}
		w.WriteHeader(500)
	}))
	defer close(block)
	client := srv.Client()
	client.Timeout = 5 * time.Second // generous: only /slow is meant to time out
	g := New(srv.URL, "item", oneToken, client, 10)
	ctx := context.Background()
	if code, _ := g.do(ctx, "GET", "/x", "", nil); code != 500 || g.counts["error"].Load() != 1 {
		t.Fatal("5xx not counted")
	}
	client.Timeout = 20 * time.Millisecond
	if code, _ := g.do(ctx, "GET", "/slow", "", nil); code != 0 || g.counts["timeout"].Load() != 1 || g.counts["error"].Load() != 1 {
		t.Fatal("a timeout is counted apart from errors")
	}
	g.target = "http://127.0.0.1:1"
	if code, _ := g.do(ctx, "GET", "/x", "", nil); code != 0 || g.counts["error"].Load() != 2 {
		t.Fatal("connection error not counted")
	}
	if code, _ := g.do(ctx, "GET", "://bad", "", nil); code != 0 {
		t.Fatal("bad URL")
	}
	if _, ok := serverTiming("app;dur=x"); ok {
		t.Fatal("bad Server-Timing")
	}
}

func TestRegister(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mux := http.NewServeMux()
	g := Register(ctx, mux, "http://127.0.0.1:1", "item", oneToken)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", "/stop", nil))
	if rec.Code != 200 || g == nil {
		t.Fatal("stop")
	}
}

func TestInFlightCapCountsSaturation(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { <-release; w.WriteHeader(200) }))
	defer srv.Close()
	g := New(srv.URL, "item", oneToken, srv.Client(), 1)
	g.tickRate = time.Millisecond
	g.Start(Profile{RPS: 5000, DurationSec: 5, ReadRatio: 1, Users: 1})
	for g.Sample().Counts["client_saturated"] == 0 {
		if !g.Sample().Running && g.Sample().Sent > 0 {
			break
		}
	}
	close(release)
	g.Stop()
	<-g.Done()
	if s := g.Sample(); s.Counts["client_saturated"] == 0 || s.Throttled <= 0 {
		t.Fatal("requests over the in-flight cap must be counted")
	}
}

func oneToken(context.Context, int) ([]string, error) { return []string{"t1"}, nil }

func TestTokenSource(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Admin-Token") != "adm" {
			w.WriteHeader(403)
			return
		}
		_, _ = w.Write([]byte(`{"tokens":["a","b"]}`))
	}))
	defer srv.Close()
	ctx := context.Background()
	if got, err := HTTPTokenSource(srv.Client(), srv.URL, "adm")(ctx, 2); err != nil || len(got) != 2 {
		t.Fatal(got, err)
	}
	for _, tt := range []struct{ url, admin string }{{srv.URL, "wrong"}, {"http://127.0.0.1:1", "adm"}, {"://bad", "adm"}} {
		if _, err := HTTPTokenSource(srv.Client(), tt.url, tt.admin)(ctx, 2); err == nil {
			t.Errorf("%s/%s: no error", tt.url, tt.admin)
		}
	}
	// A run without tokens ends at once and says why.
	g := New(srv.URL, "item", HTTPTokenSource(srv.Client(), srv.URL, "wrong"), srv.Client(), 1)
	g.Start(Profile{RPS: 10, DurationSec: 5, Users: 1})
	<-g.Done()
	if s := g.Sample(); s.Running || !strings.Contains(s.Error, "no tokens") {
		t.Fatalf("%+v", s)
	}
}
