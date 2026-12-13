package inventory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/platform/testkit"
)

// call serves one request through a mux with the production pattern; user is the
// signed-in user the auth middleware would have set.
func call(h http.HandlerFunc, pattern, method, target, body, user string, hdr map[string]string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	mux.HandleFunc(pattern, h)
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if user != "" {
		req = req.WithContext(identity.WithUser(req.Context(), user))
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

const (
	itemRoute   = "GET /v1/events/{event_id}/availability"
	holdRoute   = "POST /v1/events/{event_id}/holds"
	cancelRoute = "DELETE /v1/holds/{hold_id}"
)

func TestHandlers(t *testing.T) {
	mr, rdb := testkit.Redis(t)
	s := NewStore(rdb, "item", time.Minute, 1)
	_ = s.Reset(context.Background(), 1)
	h := NewHandler(s, telemetry.NewJourney("test"))

	if rec := call(h.GetItem, itemRoute, "GET", "/v1/events/other/availability", "", "", nil); rec.Code != 404 {
		t.Fatalf("unknown event %d", rec.Code)
	}
	rec := call(h.GetItem, itemRoute, "GET", "/v1/events/item/availability", "", "", nil)
	var item map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &item)
	if rec.Code != 200 || item["available"].(float64) != 1 {
		t.Fatalf("item %d %v", rec.Code, item)
	}
	_ = call(h.GetItem, itemRoute, "GET", "/v1/events/item/availability", "", "", nil) // served from cache

	tests := []struct {
		name, event, body, user, key string
		want                         int
	}{
		{"unknown event", "other", `{"qty":1}`, "u1", "", 404},
		{"bad body", "item", `{`, "u1", "", 400},
		{"bad qty", "item", `{"qty":11}`, "u1", "", 400},
		{"held", "item", `{"qty":1}`, "u1", "k1", 201},
		{"replay", "item", `{"qty":1}`, "u1", "k1", 200},
		{"limit", "item", `{"qty":1}`, "u1", "k2", 409},
		{"sold out", "item", `{"qty":1}`, "u2", "", 409},
	}
	var hold string
	for _, tt := range tests {
		rec := call(h.Reserve, holdRoute, "POST", "/v1/events/"+tt.event+"/holds", tt.body, tt.user, map[string]string{"Idempotency-Key": tt.key})
		if rec.Code != tt.want {
			t.Fatalf("%s: %d %s", tt.name, rec.Code, rec.Body)
		}
		if tt.want == 201 {
			var b map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &b)
			hold = b["hold_id"].(string)
		}
	}
	for _, tt := range []struct {
		name, hold, user string
		want             int
	}{{"someone else's hold", hold, "u2", 403}, {"unknown hold", "h-none", "u1", 404}, {"own hold", hold, "u1", 200}} {
		rec := call(h.CancelHold, cancelRoute, "DELETE", "/v1/holds/"+tt.hold, "", tt.user, nil)
		if rec.Code != tt.want {
			t.Fatalf("%s: %d %s", tt.name, rec.Code, rec.Body)
		}
	}

	h.ForgetCache()
	mr.Close()
	for _, tt := range []struct {
		h                     http.HandlerFunc
		pattern, method, path string
		body                  string
	}{
		{h.GetItem, itemRoute, "GET", "/v1/events/item/availability", ""},
		{h.Reserve, holdRoute, "POST", "/v1/events/item/holds", `{"qty":1}`},
		{h.CancelHold, cancelRoute, "DELETE", "/v1/holds/x", ""},
	} {
		if rec := call(tt.h, tt.pattern, tt.method, tt.path, tt.body, "u3", nil); rec.Code != 503 {
			t.Fatalf("%s with Redis down: %d", tt.path, rec.Code)
		}
	}
}

func TestSalePause(t *testing.T) {
	_, rdb := testkit.Redis(t)
	s := NewStore(rdb, "item", time.Minute, 1)
	_ = s.Reset(context.Background(), 5)
	h := NewHandler(s, telemetry.NewJourney("test"))
	h.PauseWith(func(context.Context) bool { return true })
	rec := call(h.Reserve, holdRoute, "POST", "/v1/events/item/holds", `{"qty":1}`, "u1", nil)
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), "SALE_PAUSED") || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if n, _ := s.OverdueHolds(context.Background(), time.Now(), 0); n != 0 {
		t.Fatal("no holds")
	}
}
