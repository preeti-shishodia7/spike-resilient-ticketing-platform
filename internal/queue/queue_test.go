package queue

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/platform/testkit"
)

func TestAdmit(t *testing.T) {
	tests := []struct {
		name          string
		pos, openedMs int64
		nowMs         int64
		rate          float64
		admitted      bool
		eta           float64
	}{
		{"at open, first in line waits", 1, 0, 0, 100, false, 0},
		{"after 1 s at 100/s, #100 is in", 100, 0, 1000, 100, true, 0},
		{"after 1 s at 100/s, #300 waits 2 s", 300, 0, 1000, 100, false, 2},
		{"zero rate is treated as 1/s", 2, 0, 1000, 0, false, 1},
	}
	for _, tt := range tests {
		a := Admit("t", tt.pos, tt.openedMs, tt.nowMs, tt.rate)
		if a.Admitted != tt.admitted || a.EtaSec != tt.eta {
			t.Errorf("%s: got admitted=%v eta=%v", tt.name, a.Admitted, a.EtaSec)
		}
	}
}

func TestRoom(t *testing.T) {
	mr, rdb := testkit.Redis(t)
	fake := testkit.NewDynamo()
	q := NewRoom(rdb, &dynamodb.Store{API: fake}, "item", "opened", 1000, telemetry.NewJourney("test"))
	if q.Rate() != 1000 || q.SeqKey() != "queue:item:seq" {
		t.Fatal("accessors")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events/{event_id}/queue-entries", q.JoinHandler)
	mux.HandleFunc("GET /v1/events/{event_id}/queue-entries/current", q.StatusHandler)
	do := func(method, target, user string) (int, Admission) {
		req := httptest.NewRequest(method, target, nil)
		if user != "" {
			req = req.WithContext(identity.WithUser(req.Context(), user))
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var a Admission
		_ = json.Unmarshal(rec.Body.Bytes(), &a)
		return rec.Code, a
	}
	join, current := "/v1/events/item/queue-entries", "/v1/events/item/queue-entries/current"
	tests := []struct {
		name, method, target, user string
		code                       int
		pos                        int64
	}{
		{"unknown event", "POST", "/v1/events/x/queue-entries", "u1", 404, 0},
		{"not signed in", "POST", join, "", 401, 0},
		{"not queued yet", "GET", current, "u1", 404, 0},
		{"join", "POST", join, "u1", 201, 1},
		{"join again: same position", "POST", join, "u1", 201, 1},
		{"second user", "POST", join, "u2", 201, 2},
		{"current", "GET", current, "u1", 200, 1},
		{"unknown event status", "GET", "/v1/events/x/queue-entries/current", "u1", 404, 0},
	}
	for _, tt := range tests {
		code, a := do(tt.method, tt.target, tt.user)
		if code != tt.code || a.Position != tt.pos {
			t.Fatalf("%s: %d %+v", tt.name, code, a)
		}
	}
	if fake.Len(Table) != 2 {
		t.Fatalf("entries %d", fake.Len(Table))
	}
	fake.Fail = testkit.ErrDown
	if code, _ := do("POST", join, "u3"); code != 503 {
		t.Fatalf("dynamo down: %d", code)
	}
	if code, _ := do("GET", current, "u3"); code != 503 {
		t.Fatalf("dynamo down: %d", code)
	}
	fake.Fail = nil
	mr.Close()
	if _, err := q.Join(context.Background(), "u4"); err == nil {
		t.Fatal("redis down")
	}
}
