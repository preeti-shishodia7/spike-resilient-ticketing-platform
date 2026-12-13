package switches

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ticketing/internal/platform/testkit"
)

func TestSwitches(t *testing.T) {
	mr, rdb := testkit.Redis(t)
	s := New(rdb)
	ctx := context.Background()
	if s.On(ctx, SalePause) {
		t.Fatal("off by default")
	}
	tests := []struct {
		body string
		code int
		want string
	}{
		{`{"name":"nope","on":true}`, 400, ""},
		{`{"name":"sale.pause","on":true}`, 200, `"sale.pause":true`},
		{`{"name":"sale.pause","on":false}`, 200, `"sale.pause":false`},
		{`{"name":"checkout.pause","on":true}`, 200, `"checkout.pause":true`},
	}
	for _, tt := range tests {
		rec := httptest.NewRecorder()
		s.Handler(rec, httptest.NewRequest("POST", "/v1/admin/switches", strings.NewReader(tt.body)))
		if rec.Code != tt.code || !strings.Contains(rec.Body.String(), tt.want) {
			t.Fatalf("%s: %d %s", tt.body, rec.Code, rec.Body)
		}
	}
	rec := httptest.NewRecorder()
	s.Handler(rec, httptest.NewRequest("GET", "/v1/admin/switches", nil))
	if !strings.Contains(rec.Body.String(), `"checkout.pause":true`) {
		t.Fatal(rec.Body.String())
	}
	// Redis down: the last known state stays, and setting fails.
	mr.Close()
	s.at = time.Time{}
	if !s.On(ctx, CheckoutPause) {
		t.Fatal("last known state lost")
	}
	rec = httptest.NewRecorder()
	s.Handler(rec, httptest.NewRequest("POST", "/", strings.NewReader(`{"name":"drop.mode","on":true}`)))
	if rec.Code != 503 {
		t.Fatalf("set with Redis down: %d", rec.Code)
	}
	c, cancel := context.WithCancel(ctx)
	cancel()
	s.RunGauges(c, time.Millisecond)
}
