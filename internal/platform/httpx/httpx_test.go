package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWriteJSONAndError(t *testing.T) {
	rec := httptest.NewRecorder()
	Error(rec, 418, "TEAPOT")
	var body map[string]string
	if rec.Code != 418 || rec.Header().Get("Content-Type") != "application/json" || json.Unmarshal(rec.Body.Bytes(), &body) != nil || body["error"] != "TEAPOT" {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
}

func TestNewIDIsUnique(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		id := NewID()
		if len(id) != 20 || seen[id] {
			t.Fatalf("bad or repeated id %q", id)
		}
		seen[id] = true
	}
}

func TestPoolShedsAtItsLimit(t *testing.T) {
	p := NewPool("test", 1)
	entered, release := make(chan struct{}), make(chan struct{})
	h := Instrument(p.Wrap(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		WriteJSON(w, 200, "ok")
	}))
	done := make(chan int)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/x", nil))
		done <- rec.Code
	}()
	<-entered
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/x", nil))
	if rec.Code != 503 || rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("second request: got %d, want 503 with Retry-After", rec.Code)
	}
	close(release)
	if code := <-done; code != 200 {
		t.Fatalf("first request: got %d", code)
	}
}

func TestInstrumentSkipsProbesAndFlushes(t *testing.T) {
	mux := NewMux()
	ready := false
	Ready(mux, func() bool { return ready })
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, _ *http.Request) { w.(http.Flusher).Flush() })
	h := Instrument(mux)
	tests := []struct {
		path string
		want int
	}{{"/healthz", 200}, {"/readyz", 503}, {"/metrics", 200}, {"/stream", 200}, {"/nope", 404}}
	for _, tt := range tests {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", tt.path, nil))
		if rec.Code != tt.want {
			t.Errorf("%s: got %d, want %d", tt.path, rec.Code, tt.want)
		}
	}
	ready = true
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 200 {
		t.Fatalf("readyz when ready: %d", rec.Code)
	}
}

func TestGate(t *testing.T) {
	ok := false
	h := Gate(func() bool { return ok }, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	for _, tt := range []struct {
		ready bool
		want  int
	}{{false, 503}, {true, 204}} {
		ok = tt.ready
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest("GET", "/", nil))
		if rec.Code != tt.want {
			t.Errorf("ready=%v: got %d, want %d", tt.ready, rec.Code, tt.want)
		}
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	req, _ := http.NewRequestWithContext(context.Background(), "GET", url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestServeShutsDownInOrder(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	mux := NewMux()
	Ready(mux, func() bool { return true })
	entered, release := make(chan struct{}), make(chan struct{})
	reqCtxErr := make(chan error, 1)
	mux.HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		reqCtxErr <- r.Context().Err()
		_, _ = w.Write([]byte("done"))
	})
	inDelay, endDelay := make(chan struct{}), make(chan struct{})
	sig, signal := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- Serve(sig, "", mux, Drain{Timeout: 5 * time.Second, listener: ln,
			wait: func(time.Duration) { close(inDelay); <-endDelay }})
	}()
	if code, _ := get(t, base+"/readyz"); code != 200 {
		t.Fatalf("readyz before shutdown: %d", code)
	}
	slow := make(chan int, 1)
	go func() { code, _ := get(t, base+"/slow"); slow <- code }()
	<-entered
	signal() // SIGTERM with a request in flight

	<-inDelay
	if code, _ := get(t, base+"/readyz"); code != 503 {
		t.Fatalf("readyz during the delay: %d, want 503", code)
	}
	if code, body := get(t, base+"/healthz"); code != 200 || body != "ok" {
		t.Fatalf("other routes during the delay: %d %s", code, body)
	}
	close(endDelay)
	select {
	case err := <-served:
		t.Fatalf("Serve returned before the in-flight request finished: %v", err)
	default:
	}
	close(release)
	if code := <-slow; code != 200 {
		t.Fatalf("in-flight request: %d, want 200", code)
	}
	if err := <-reqCtxErr; err != nil {
		t.Fatalf("the signal cancelled the request context: %v", err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	if code, _ := get(t, base+"/healthz"); code != 0 {
		t.Fatal("still listening after Serve returned")
	}
}

func TestServeDrainTimeout(t *testing.T) {
	ln, _ := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	mux := NewMux()
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	mux.HandleFunc("GET /stuck", func(http.ResponseWriter, *http.Request) { close(entered); <-release })
	sig, signal := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- Serve(sig, "", mux, Drain{Timeout: 50 * time.Millisecond, listener: ln, wait: func(time.Duration) {}})
	}()
	go func() { _, _ = get(t, "http://"+ln.Addr().String()+"/stuck") }()
	<-entered
	signal()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	if err := Serve(context.Background(), "bad::addr", NewMux(), DrainFromEnv()); err == nil || errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("bad address: got %v", err)
	}
	Step(time.Now(), "test")
}
