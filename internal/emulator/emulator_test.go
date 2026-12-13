package emulator

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"ticketing/internal/payments"
	"ticketing/internal/platform/telemetry"
)

// fakeCluster stands in for the Kubernetes API (one HPA), the webhook service and the
// load generator.
type fakeCluster struct {
	mu        sync.Mutex
	min       int
	webhooks  int
	sigOK     bool
	loadStart int
	scales    []string
	scaled    chan struct{}
}

func (f *fakeCluster) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/apis/autoscaling/v2/namespaces/ns/horizontalpodautoscalers/hpa", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"message":"no"}`))
			return
		}
		if r.Method == http.MethodPatch {
			var p struct {
				Spec struct {
					MinReplicas int `json:"minReplicas"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&p)
			f.min = p.Spec.MinReplicas
		}
		_, _ = w.Write([]byte(`{"spec":{"minReplicas":` + itoa(f.min) + `,"maxReplicas":8},"status":{"currentReplicas":2,"desiredReplicas":2}}`))
	})
	mux.HandleFunc("/apis/apps/v1/namespaces/ns/deployments/{name}/scale", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.scales = append(f.scales, r.PathValue("name")+string(b))
		f.mu.Unlock()
		if f.scaled != nil {
			f.scaled <- struct{}{}
		}
		_, _ = w.Write([]byte(`{}`))
	})
	mux.HandleFunc("/webhook", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.webhooks++
		f.sigOK = payments.Verify("k", b, r.Header.Get(payments.SignatureHeader))
		f.mu.Unlock()
	})
	mux.HandleFunc("/loadgen/", func(_ http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		if strings.HasSuffix(r.URL.Path, "/start") {
			f.loadStart++
		}
		f.mu.Unlock()
	})
	return mux
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

func setup(t *testing.T) (*fakeCluster, *http.ServeMux) {
	t.Helper()
	f := &fakeCluster{min: 2}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	e := New(Config{APIURL: srv.URL, AuthURL: srv.URL, AdminToken: "adm", TurnstileKey: "tk", WebhookURL: srv.URL + "/webhook", LoadgenURL: srv.URL + "/loadgen", PromURL: srv.URL,
		WebhookSecret: "k", HPAName: "hpa", Namespace: "ns", BaselinePods: 2, MaxPrewarm: 6},
		NewKube(srv.Client(), srv.URL, "tok"), telemetry.NewJourney("test"))
	mux := http.NewServeMux()
	if err := e.Register(mux); err != nil {
		t.Fatal(err)
	}
	return f, mux
}

func do(mux *http.ServeMux, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

func TestPrewarmAndHPA(t *testing.T) {
	f, mux := setup(t)
	tests := []struct {
		body string
		want int
		min  int
	}{{`{"pods":9}`, 400, 2}, {`{"pods":1}`, 400, 2}, {`{"pods":5}`, 200, 5}}
	for _, tt := range tests {
		if rec := do(mux, "POST", "/ops/prewarm", tt.body); rec.Code != tt.want || f.min != tt.min {
			t.Fatalf("%s: %d min %d", tt.body, rec.Code, f.min)
		}
	}
	rec := do(mux, "GET", "/ops/hpa", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"min":5`) {
		t.Fatalf("hpa %d %s", rec.Code, rec.Body)
	}
}

func TestScheduleAndCancel(t *testing.T) {
	f, mux := setup(t)
	if rec := do(mux, "POST", "/ops/schedule", `{"lead_sec":5,"pods":3,"load":{}}`); rec.Code != 400 {
		t.Fatal("lead below 10 s must be refused")
	}
	if rec := do(mux, "POST", "/ops/schedule", `{"lead_sec":600,"pods":4,"load":{"rps":10,"duration_sec":30}}`); rec.Code != 202 {
		t.Fatalf("schedule %d", rec.Code)
	}
	for !strings.Contains(do(mux, "GET", "/ops/schedule", "").Body.String(), `"phase":"prewarmed"`) {
		if strings.Contains(do(mux, "GET", "/ops/schedule", "").Body.String(), `"phase":"error"`) {
			t.Fatal("schedule failed")
		}
	}
	f.mu.Lock()
	if f.min != 4 {
		t.Fatalf("pre-warm min %d", f.min)
	}
	f.mu.Unlock()
	if rec := do(mux, "DELETE", "/ops/schedule", ""); rec.Code != 200 {
		t.Fatal("cancel")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.min != 2 || f.loadStart != 0 {
		t.Fatalf("after cancel: min %d, load starts %d", f.min, f.loadStart)
	}
}

func TestPSPCompleteSendsSignedWebhook(t *testing.T) {
	f, mux := setup(t)
	if rec := do(mux, "POST", "/psp/complete", `{}`); rec.Code != 400 {
		t.Fatal("order id required")
	}
	rec := do(mux, "POST", "/psp/complete", `{"order_id":"o1","approved":true}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "AUTHORISED") || f.webhooks != 1 || !f.sigOK {
		t.Fatalf("complete %d %s", rec.Code, rec.Body)
	}
	if rec := do(mux, "GET", "/bank/o1", ""); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Demo Bank") {
		t.Fatal("bank page")
	}
	if rec := do(mux, "GET", "/", ""); rec.Code != 200 {
		t.Fatal("index")
	}
}

func TestKubeErrors(t *testing.T) {
	_, mux := setup(t)
	_ = mux
	k := NewKube(http.DefaultClient, "http://127.0.0.1:1", "tok")
	if _, err := k.HPA(context.Background(), "ns", "hpa", nil); err == nil {
		t.Fatal("unreachable API server")
	}
	srv := httptest.NewServer((&fakeCluster{}).handler())
	defer srv.Close()
	if _, err := NewKube(srv.Client(), srv.URL, "wrong").HPA(context.Background(), "ns", "hpa", nil); err == nil {
		t.Fatal("401 must be an error")
	}
}

func TestTurnstileStandIn(t *testing.T) {
	_, mux := setup(t)
	for _, tt := range []struct {
		form string
		ok   bool
	}{{"secret=tk&response=demo-pass", true}, {"secret=tk&response=other", false}, {"secret=wrong&response=demo-pass", false}} {
		req := httptest.NewRequest("POST", "/turnstile/v0/siteverify", strings.NewReader(tt.form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if strings.Contains(rec.Body.String(), `"success":true`) != tt.ok {
			t.Errorf("%s: %s", tt.form, rec.Body)
		}
	}
}

func TestStopStore(t *testing.T) {
	f := &fakeCluster{min: 2, scaled: make(chan struct{}, 2)}
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	e := New(Config{APIURL: srv.URL, AuthURL: srv.URL, Namespace: "ns", HPAName: "hpa"}, NewKube(srv.Client(), srv.URL, "tok"), telemetry.NewJourney("test"))
	release := make(chan struct{})
	e.sleep = func(time.Duration) { <-release }
	mux := http.NewServeMux()
	if err := e.Register(mux); err != nil {
		t.Fatal(err)
	}
	do := func(method, path, body string) (int, string) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		return rec.Code, rec.Body.String()
	}
	tests := []struct {
		path, body string
		code       int
	}{
		{"/ops/stop/redis", `{"seconds":10}`, 400},
		{"/ops/stop/kafka", `{"seconds":1}`, 400},
		{"/ops/stop/kafka", `{"seconds":10}`, 202},
		{"/ops/stop/kafka", `{"seconds":10}`, 409},
	}
	for _, tt := range tests {
		if code, body := do("POST", tt.path, tt.body); code != tt.code {
			t.Fatalf("%s %s: %d %s", tt.path, tt.body, code, body)
		}
	}
	if _, body := do("GET", "/ops/stop", ""); !strings.Contains(body, "kafka") {
		t.Fatal(body)
	}
	close(release)
	<-f.scaled
	<-f.scaled
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.scales) != 2 || !strings.Contains(f.scales[0], `"replicas":0`) || !strings.Contains(f.scales[1], `"replicas":1`) {
		t.Fatalf("scales %v", f.scales)
	}
}
