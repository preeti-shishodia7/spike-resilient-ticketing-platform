package dynamodb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"ticketing/internal/platform/testkit"
)

func TestStore(t *testing.T) {
	ctx := context.Background()
	fake := testkit.NewDynamo()
	s := &Store{API: fake}
	if err := s.EnsureTables(ctx, "t", "t"); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "t", map[string]string{"pk": "a", "v": "1"}); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		run  func() (bool, error)
		want bool
	}{
		{"put new on existing", func() (bool, error) { return s.PutNew(ctx, "t", map[string]string{"pk": "a"}) }, false},
		{"put new on new", func() (bool, error) { return s.PutNew(ctx, "t", map[string]string{"pk": "b"}) }, true},
		{"set if matches", func() (bool, error) { return s.SetIf(ctx, "t", "a", "v", "1", "2") }, true},
		{"set if stale", func() (bool, error) { return s.SetIf(ctx, "t", "a", "v", "1", "3") }, false},
	}
	for _, tt := range tests {
		if got, err := tt.run(); err != nil || got != tt.want {
			t.Errorf("%s: got %v, %v", tt.name, got, err)
		}
	}
	m, err := s.Get(ctx, "t", "a")
	if err != nil || m["v"] != "2" {
		t.Fatalf("get: %v %v", m, err)
	}
	if m, err := s.Get(ctx, "t", "missing"); err != nil || m != nil {
		t.Fatalf("missing: %v %v", m, err)
	}
	fake.Fail = testkit.ErrDown
	if _, err := s.PutNew(ctx, "t", map[string]string{"pk": "c"}); err == nil {
		t.Fatal("down: PutNew must fail")
	}
	if _, err := s.SetIf(ctx, "t", "a", "v", "2", "4"); err == nil {
		t.Fatal("down: SetIf must fail")
	}
	if err := s.EnsureTables(ctx, "x"); err == nil {
		t.Fatal("down: EnsureTables must fail")
	}
}

// Connect talks the DynamoDB JSON protocol; an endpoint that accepts CreateTable is enough.
func TestConnect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	if s := Connect(context.Background(), srv.URL, "t"); s == nil || s.API == nil {
		t.Fatal("no store")
	}
}
