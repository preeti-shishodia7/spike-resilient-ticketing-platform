package payments

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/platform/telemetry"
	"ticketing/internal/platform/testkit"
)

func TestBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(2, 10*time.Second)
	b.now = func() time.Time { return now }
	steps := []struct {
		name  string
		allow bool
		done  *bool
	}{
		{"closed", true, ptr(false)},
		{"one failure, still closed", true, ptr(false)},
		{"open after threshold", false, nil},
	}
	for _, s := range steps {
		if got := b.Allow(); got != s.allow {
			t.Fatalf("%s: Allow = %v", s.name, got)
		}
		if s.done != nil {
			b.Done(*s.done)
		}
	}
	now = now.Add(11 * time.Second)
	if !b.Allow() {
		t.Fatal("half-open must let one probe through")
	}
	if b.Allow() {
		t.Fatal("half-open must let only one probe through")
	}
	b.Done(true)
	if !b.Allow() {
		t.Fatal("closed after a good probe")
	}
}

func ptr(b bool) *bool { return &b }

func TestSignature(t *testing.T) {
	body := []byte(`{"order_id":"o1"}`)
	sig := Sign("s3cret", body)
	tests := []struct {
		name, secret, sig string
		body              []byte
		want              bool
	}{
		{"valid", "s3cret", sig, body, true},
		{"tampered body", "s3cret", sig, []byte(`{"order_id":"o2"}`), false},
		{"wrong secret", "other", sig, body, false},
		{"empty secret never verifies", "", Sign("", body), body, false},
		{"missing signature", "s3cret", "", body, false},
	}
	for _, tt := range tests {
		if got := Verify(tt.secret, tt.body, tt.sig); got != tt.want {
			t.Errorf("%s: got %v", tt.name, got)
		}
	}
}

type fakeProducer struct {
	err  error
	recs []*kgo.Record
}

func (f *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.recs = append(f.recs, rs...)
	return kgo.ProduceResults{{Record: rs[0], Err: f.err}}
}

func TestWebhook(t *testing.T) {
	prod := &fakeProducer{}
	h := NewWebhook("k", "payment.events", prod, telemetry.NewJourney("test"))
	mux := http.NewServeMux()
	mux.Handle("POST /v1/webhooks/psp/{provider}", h)
	good := `{"order_id":"o1","result":"AUTHORISED","psp_ref":"p1"}`
	if rec := httptest.NewRecorder(); func() int {
		mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/webhooks/psp/other", strings.NewReader(good)))
		return rec.Code
	}() != 404 {
		t.Fatal("unknown provider must be 404")
	}
	tests := []struct {
		name, body, sig string
		prodErr         error
		want            int
	}{
		{"bad signature", good, "nope", nil, 401},
		{"unknown result", `{"order_id":"o1","result":"X"}`, Sign("k", []byte(`{"order_id":"o1","result":"X"}`)), nil, 400},
		{"valid", good, Sign("k", []byte(good)), nil, 200},
		{"kafka down: PSP retries", good, Sign("k", []byte(good)), errors.New("down"), 503},
	}
	for _, tt := range tests {
		prod.err = tt.prodErr
		req := httptest.NewRequest("POST", "/v1/webhooks/psp/mock", strings.NewReader(tt.body))
		req.Header.Set(SignatureHeader, tt.sig)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Fatalf("%s: %d", tt.name, rec.Code)
		}
	}
	if len(prod.recs) != 2 || string(prod.recs[0].Key) != "o1" || prod.recs[0].Topic != "payment.events" {
		t.Fatalf("records %v", prod.recs)
	}
}

func newPSP(t *testing.T, r ...float64) (*MockPSP, func(map[string]any)) {
	t.Helper()
	_, rdb := testkit.Redis(t)
	p := NewMockPSP(rdb, telemetry.NewJourney("test"))
	p.timeout, p.sleep = time.Millisecond, func(time.Duration) {}
	i := 0
	p.rand = func() float64 { v := r[i%len(r)]; i++; return v }
	return p, func(m map[string]any) {
		rdb.HSet(context.Background(), ChaosKey, m)
		p.loadedAt = time.Time{}
	}
}

func TestMockPSPCharge(t *testing.T) {
	ctx := context.Background()
	chaos := map[string]any{"timeout_before_charge_rate": "0.2", "timeout_after_charge_rate": "0.2", "latency_ms": "1"}
	tests := []struct {
		name    string
		rolls   []float64 // first roll picks the fault, second the decline
		err     error
		status  string
		charges string
	}{
		{"charged", []float64{0.9, 0.9}, nil, Paid, "1"},
		{"declined", []float64{0.9, 0.01}, ErrDeclined, Declined, ""},
		{"timeout before charging: nothing recorded", []float64{0.1}, ErrUnknown, NoPayment, ""},
		{"timeout after charging: recorded, reply lost", []float64{0.3, 0.9}, ErrUnknown, Paid, "1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, set := newPSP(t, append(tt.rolls, 0.9)...) // last roll: the status query reaches the PSP
			set(chaos)
			if _, err := p.Charge(ctx, "o1"); !errors.Is(err, tt.err) {
				t.Fatalf("charge: %v", err)
			}
			if st, err := p.Status(ctx, "o1"); err != nil || st != tt.status {
				t.Fatalf("status %q %v", st, err)
			}
			if got := p.rdb.HGet(ctx, LedgerPrefix+"o1", "charges").Val(); got != tt.charges {
				t.Fatalf("charges %q", got)
			}
		})
	}
}

func TestMockPSPNeverChargesTwice(t *testing.T) {
	ctx := context.Background()
	p, _ := newPSP(t, 0.9)
	for range 5 {
		if ref, err := p.Charge(ctx, "o1"); err != nil || ref != "psp_o1" {
			t.Fatal(ref, err)
		}
	}
	if got := p.rdb.HGet(ctx, LedgerPrefix+"o1", "charges").Val(); got != "1" {
		t.Fatalf("charged %s times", got)
	}
}

func TestMockPSPStatusAndStart(t *testing.T) {
	ctx := context.Background()
	p, set := newPSP(t, 0.1)
	set(map[string]any{"timeout_before_charge_rate": "0.5", "latency_ms": "1"})
	if _, err := p.Status(ctx, "o1"); !errors.Is(err, ErrUnknown) {
		t.Fatalf("an unreachable PSP gives no answer: %v", err)
	}
	if err := p.Start(ctx, "o1"); !errors.Is(err, ErrPSPUnavailable) {
		t.Fatalf("start timeout: %v", err)
	}
	set(map[string]any{"timeout_before_charge_rate": "0", "timeout_after_charge_rate": "0", "latency_ms": "1"})
	if err := p.Start(ctx, "o2"); err != nil {
		t.Fatal(err)
	}
	if c := p.Settings(ctx); c.Latency != time.Millisecond || c.TimeoutBeforeCharge != 0 {
		t.Fatalf("settings %+v", c)
	}
	// Breaker open: fail fast, nothing sent.
	for range 5 {
		p.br.Done(false)
	}
	if _, err := p.Charge(ctx, "o3"); !errors.Is(err, ErrPSPUnavailable) {
		t.Fatalf("breaker open: %v", err)
	}
	if err := p.Start(ctx, "o4"); !errors.Is(err, ErrPSPUnavailable) {
		t.Fatalf("breaker open: %v", err)
	}
}

func TestClearLedger(t *testing.T) {
	mr, rdb := testkit.Redis(t)
	ctx := context.Background()
	rdb.HSet(ctx, LedgerPrefix+"a", "result", Paid)
	rdb.HSet(ctx, LedgerPrefix+"b", "result", Paid)
	rdb.Set(ctx, "other", 1, 0)
	if err := ClearLedger(ctx, rdb); err != nil || len(mr.Keys()) != 1 {
		t.Fatalf("err %v keys %v", err, mr.Keys())
	}
	mr.Close()
	if ClearLedger(ctx, rdb) == nil {
		t.Fatal("Redis down must fail")
	}
}
