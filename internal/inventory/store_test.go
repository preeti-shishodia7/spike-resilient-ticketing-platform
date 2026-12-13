package inventory

import (
	"context"
	"sync"
	"testing"
	"time"

	"ticketing/internal/platform/testkit"
)

func newStore(t *testing.T, stock int) *Store {
	t.Helper()
	_, rdb := testkit.Redis(t)
	s := NewStore(rdb, "item", time.Minute, 2)
	if err := s.Reset(context.Background(), stock); err != nil {
		t.Fatal(err)
	}
	return s
}

func counts(t *testing.T, s *Store) Counts {
	t.Helper()
	c, err := s.Counts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestReserveOutcomes(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, 3)
	tests := []struct {
		name, user, key string
		qty             int
		want            Outcome
	}{
		{"first hold", "u1", "k1", 1, Reserved},
		{"same key replays", "u1", "k1", 1, Replayed},
		{"second hold", "u1", "k2", 1, Reserved},
		{"per-user limit", "u1", "k3", 1, Limit},
		{"other user", "u2", "k1", 1, Reserved},
		{"sold out", "u3", "k1", 1, SoldOut},
	}
	ids := map[string]string{}
	for _, tt := range tests {
		got, id, err := s.Reserve(ctx, tt.user, tt.qty, tt.key, tt.name)
		if err != nil || got != tt.want {
			t.Fatalf("%s: got %v %v", tt.name, got, err)
		}
		if tt.want == Replayed && id != ids["u1k1"] {
			t.Fatalf("replay returned %q, want %q", id, ids["u1k1"])
		}
		if tt.want == Reserved {
			ids[tt.user+tt.key] = id
		}
	}
	if c := counts(t, s); c != (Counts{Total: 3, Available: 0, Held: 3, Sold: 0}) || !c.Balanced() {
		t.Fatalf("counts %+v", c)
	}
}

func TestNoOversellUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, 50)
	var wg sync.WaitGroup
	var mu sync.Mutex
	held := 0
	for i := range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u := "u" + string(rune('a'+i%26)) + string(rune('a'+i/26))
			if out, _, err := s.Reserve(ctx, u, 1, "k", "h"+u); err == nil && out == Reserved {
				mu.Lock()
				held++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if c := counts(t, s); held != 50 || c.Available != 0 || c.Held != 50 || !c.Balanced() {
		t.Fatalf("held %d, counts %+v", held, c)
	}
}

func TestHoldLifecycle(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, 10)
	_, h, _ := s.Reserve(ctx, "u1", 2, "k", "h1")
	tests := []struct {
		name string
		run  func() (CheckoutCode, int, error)
		code CheckoutCode
		qty  int
	}{
		{"not your hold", func() (CheckoutCode, int, error) { return s.BeginCheckout(ctx, h, "u2") }, NotYourHold, 0},
		{"checkout", func() (CheckoutCode, int, error) { return s.BeginCheckout(ctx, h, "u1") }, CheckoutOK, 2},
		{"checkout again", func() (CheckoutCode, int, error) { return s.BeginCheckout(ctx, h, "u1") }, AlreadyPaying, 0},
		{"gone", func() (CheckoutCode, int, error) { return s.BeginCheckout(ctx, "nope", "u1") }, HoldGone, 0},
	}
	for _, tt := range tests {
		code, qty, err := tt.run()
		if err != nil || code != tt.code || qty != tt.qty {
			t.Fatalf("%s: %v %d %v", tt.name, code, qty, err)
		}
	}
	// An IN_PAYMENT hold is not released by time or by a HELD-only release.
	if n, _ := s.ExpireDue(ctx, time.Now().Add(time.Hour), 10); n != 0 {
		t.Fatal("reaper released a hold in payment")
	}
	if n, _ := s.Release(ctx, h, Held); n != 0 {
		t.Fatal("HELD-only release took an IN_PAYMENT hold")
	}
	if err := s.UndoCheckout(ctx, h); err != nil {
		t.Fatal(err)
	}
	if m, _ := s.Hold(ctx, h); m["state"] != Held {
		t.Fatalf("undo: state %q", m["state"])
	}
	if n, err := s.Confirm(ctx, h); err != nil || n != 2 {
		t.Fatalf("confirm %d %v", n, err)
	}
	if n, _ := s.Confirm(ctx, h); n != 0 {
		t.Fatal("confirm is not idempotent")
	}
	if ok, _ := s.HoldExists(ctx, h); ok {
		t.Fatal("confirmed hold still exists")
	}
	if c := counts(t, s); c.Sold != 2 || c.Held != 0 || c.Available != 8 || !c.Balanced() {
		t.Fatalf("counts %+v", c)
	}
	if w, _ := s.HoldsWaiting(ctx); w != 0 {
		t.Fatalf("waiting %d", w)
	}
}

func TestExpiryReturnsUnits(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, 5)
	_, h, _ := s.Reserve(ctx, "u1", 2, "k", "h1")
	if n, _ := s.ExpireDue(ctx, time.Now(), 10); n != 0 {
		t.Fatal("expired before its time")
	}
	if n, _ := s.ExpireDue(ctx, time.Now().Add(2*time.Minute), 10); n != 1 {
		t.Fatal("not expired after its time")
	}
	if n, _ := s.Release(ctx, h, ""); n != 0 {
		t.Fatal("double release")
	}
	if c := counts(t, s); c.Available != 5 || c.Held != 0 {
		t.Fatalf("counts %+v", c)
	}
	// The user's limit is freed too.
	if out, _, _ := s.Reserve(ctx, "u1", 2, "k2", "h2"); out != Reserved {
		t.Fatalf("limit not freed: %v", out)
	}
}

func TestLoadKeepsExistingSale(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, 5)
	_, _, _ = s.Reserve(ctx, "u1", 1, "k", "h1")
	if err := s.Load(ctx, 99); err != nil {
		t.Fatal(err)
	}
	if c := counts(t, s); c.Total != 5 || c.Available != 4 {
		t.Fatalf("Load overwrote the sale: %+v", c)
	}
	if s.Item() != "item" || s.HoldTTL() != time.Minute || s.OpenedKey() == "" || s.UserKey("u") != "user:item:u" {
		t.Fatal("accessors")
	}
}

func TestBackgroundLoopsStopWithContext(t *testing.T) {
	s := newStore(t, 5)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.RunReaper(ctx, time.Millisecond)
	s.RunGauges(ctx, time.Millisecond)
}

func TestErrorsWhenRedisIsDown(t *testing.T) {
	ctx := context.Background()
	mr, rdb := testkit.Redis(t)
	s := NewStore(rdb, "item", time.Minute, 2)
	mr.Close()
	if _, _, err := s.Reserve(ctx, "u", 1, "k", "h"); err == nil {
		t.Fatal("reserve")
	}
	if _, _, err := s.BeginCheckout(ctx, "h", "u"); err == nil {
		t.Fatal("checkout")
	}
	if _, err := s.Counts(ctx); err == nil {
		t.Fatal("counts")
	}
	if _, err := s.ExpireDue(ctx, time.Now(), 1); err == nil {
		t.Fatal("expire")
	}
	if err := s.Reset(ctx, 1); err == nil {
		t.Fatal("reset")
	}
}
