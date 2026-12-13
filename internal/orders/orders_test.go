package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/inventory"
	"ticketing/internal/payments"
	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/postgres"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/platform/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.RunWithPostgres(m)) }

// ---- pure decisions ----

func TestDecide(t *testing.T) {
	temp := errors.New("timeout")
	tests := []struct {
		name    string
		err     error
		attempt int
		elapsed time.Duration
		want    Decision
	}{
		{"temporary, first attempt", temp, 1, 0, Retry},
		{"temporary, attempts used up", temp, 6, 0, DeadLetter},
		{"temporary, time used up", temp, 2, time.Minute, DeadLetter},
		{"poison", fmt.Errorf("%w: bad", ErrPoison), 1, 0, DeadLetter},
		{"constraint violation", &pgconn.PgError{Code: "23505"}, 1, 0, DeadLetter},
		{"data exception", &pgconn.PgError{Code: "22P02"}, 1, 0, DeadLetter},
		{"connection error", &pgconn.PgError{Code: "08006"}, 1, 0, Retry},
	}
	for _, tt := range tests {
		if got := Decide(tt.err, tt.attempt, tt.elapsed, 5, time.Minute); got != tt.want {
			t.Errorf("%s: got %v", tt.name, got)
		}
	}
}

func TestOutcomeAndCommand(t *testing.T) {
	tests := []struct{ result, status, reason string }{
		{Authorised, Confirmed, ""}, {Declined, Failed, "PSP_DECLINED"}, {Expired, Failed, "PAYMENT_TIMEOUT"},
		{NoPaymentResult, Failed, "PSP_UNAVAILABLE"},
	}
	for _, tt := range tests {
		if s, r, err := Outcome(tt.result); err != nil || s != tt.status || r != tt.reason {
			t.Errorf("%s: %s %s %v", tt.result, s, r, err)
		}
	}
	if _, _, err := Outcome("BOGUS"); !errors.Is(err, ErrPoison) {
		t.Error("unknown result must be poison")
	}
	if OrderIDFor("h-abc") != "o-abc" || OrderIDFor("x") != "o-x" {
		t.Error("OrderIDFor")
	}
	if !ValidMethod("card") || !ValidMethod("upi") || ValidMethod("cash") {
		t.Error("ValidMethod")
	}
	if (CheckoutCmd{OrderID: "o", HoldID: "h", Qty: 1}).Validate() != nil || (CheckoutCmd{OrderID: "o"}).Validate() == nil {
		t.Error("Validate")
	}
	if len(Topics(3)) != 4 {
		t.Error("Topics")
	}
}

// ---- fixtures ----

type fakePSP struct {
	mu                  sync.Mutex
	chargeErr, startErr error
	status              string // status-query answer; "" = no answer (unknown)
	statusFail          error  // when set, the status query fails with it
	charges, starts     int
	queries             int
	block               func(context.Context) error // runs before a charge (shutdown tests)
}

func (p *fakePSP) Status(_ context.Context, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queries++
	if p.statusFail != nil {
		return "", p.statusFail
	}
	if p.status == "" {
		return "", payments.ErrUnknown
	}
	return p.status, nil
}

func (p *fakePSP) Charge(ctx context.Context, key string) (string, error) {
	if p.block != nil {
		if err := p.block(ctx); err != nil {
			return "", err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.charges++
	if p.chargeErr != nil {
		return "", p.chargeErr
	}
	return "psp_" + key, nil
}

func (p *fakePSP) Start(_ context.Context, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.starts++
	return p.startErr
}

type fakeProducer struct {
	mu   sync.Mutex
	err  error
	recs []*kgo.Record
}

func (f *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.recs = append(f.recs, rs...)
	}
	return kgo.ProduceResults{{Record: rs[0], Err: f.err}}
}

func (f *fakeProducer) topics() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, r := range f.recs {
		out = append(out, r.Topic)
	}
	return out
}

type env struct {
	pg   *pgxpool.Pool
	inv  *inventory.Store
	repo *Repo
	view *ReadModel
	ddb  *testkit.Dynamo
	psp  *fakePSP
	prod *fakeProducer
	w    *Worker
}

func setup(t *testing.T, group string) *env {
	t.Helper()
	ctx := context.Background()
	pg, err := postgres.Connect(ctx, testkit.PostgresURL(), 4, Schema...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	if _, err := pg.Exec(ctx, `TRUNCATE orders`); err != nil {
		t.Fatal(err)
	}
	_, rdb := testkit.Redis(t)
	inv := inventory.NewStore(rdb, "item", time.Minute, 5)
	_ = inv.Reset(ctx, 10)
	e := &env{pg: pg, inv: inv, repo: NewRepo(pg), ddb: testkit.NewDynamo(), psp: &fakePSP{}, prod: &fakeProducer{}}
	e.view = NewReadModel(&dynamodb.Store{API: e.ddb})
	e.w = NewWorker(Groups[group], WorkerConfig{RetryMax: 2, RetryFor: time.Minute, Concurrency: 4, ActionDeadline: time.Minute},
		inv, e.repo, e.view, e.psp, e.prod, telemetry.NewJourney("test"))
	e.w.sleep = func(context.Context, time.Duration) bool { return true }
	return e
}

// hold reserves qty units and moves them to IN_PAYMENT, as the purchase service does.
func (e *env) hold(t *testing.T, user string) CheckoutCmd {
	t.Helper()
	ctx := context.Background()
	_, h, err := e.inv.Reserve(ctx, user, 1, "k-"+user, "h-"+user)
	if err != nil {
		t.Fatal(err)
	}
	if code, _, _ := e.inv.BeginCheckout(ctx, h, user); code != inventory.CheckoutOK {
		t.Fatalf("checkout %v", code)
	}
	return CheckoutCmd{OrderID: OrderIDFor(h), HoldID: h, UserID: user, ItemID: "item", Qty: 1}
}

func (e *env) status(t *testing.T, id string) State {
	t.Helper()
	s, _, err := e.repo.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (e *env) counts(t *testing.T) inventory.Counts {
	t.Helper()
	c, _ := e.inv.Counts(context.Background())
	return c
}

// ---- checkout worker ----

func TestProcessCard(t *testing.T) {
	tests := []struct {
		name        string
		chargeErr   error
		status      string
		sold, avail int
	}{
		{"charged", nil, Confirmed, 1, 9},
		{"declined", payments.ErrDeclined, Failed, 0, 10},
		{"breaker open", payments.ErrPSPUnavailable, Failed, 0, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := setup(t, "checkout")
			e.psp.chargeErr = tt.chargeErr
			cmd := e.hold(t, "u1")
			if err := e.w.Process(context.Background(), cmd); err != nil {
				t.Fatal(err)
			}
			if s := e.status(t, cmd.OrderID); s.Status != tt.status {
				t.Fatalf("status %s", s.Status)
			}
			if c := e.counts(t); c.Sold != tt.sold || c.Available != tt.avail || !c.Balanced() {
				t.Fatalf("counts %+v", c)
			}
			// Replay: no second charge, same outcome.
			if err := e.w.Process(context.Background(), cmd); err != nil || e.psp.charges != 1 {
				t.Fatalf("replay: %v, charges %d", err, e.psp.charges)
			}
			v, _ := e.view.Get(context.Background(), cmd.OrderID)
			if v["status"] != tt.status {
				t.Fatalf("read model %v", v)
			}
		})
	}
}

func TestProcessCustomerActionParksAndPaymentCloses(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	cmd := e.hold(t, "u1")
	cmd.Method = "card_otp"
	if err := e.w.Process(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if s := e.status(t, cmd.OrderID); s.Status != Pending || s.PayState != PayActionRequired {
		t.Fatalf("not parked: %+v", s)
	}
	if err := e.w.Process(ctx, cmd); err != nil || e.psp.starts != 1 {
		t.Fatalf("replay must not start again: %v %d", err, e.psp.starts)
	}
	v, _ := e.view.Get(ctx, cmd.OrderID)
	if v["payment"] != PayActionRequired || !strings.HasPrefix(v["next_action"], "/bank/") {
		t.Fatalf("view %v", v)
	}
	results := setupWorkerFor(e, "payment-result")
	if err := results.ApplyPayment(ctx, payments.Event{OrderID: cmd.OrderID, Result: Authorised, PSPRef: "p"}); err != nil {
		t.Fatal(err)
	}
	if s := e.status(t, cmd.OrderID); s.Status != Confirmed {
		t.Fatalf("status %+v", s)
	}
	// A late decline after the confirmation changes nothing.
	_ = results.ApplyPayment(ctx, payments.Event{OrderID: cmd.OrderID, Result: Declined})
	if s := e.status(t, cmd.OrderID); s.Status != Confirmed || e.counts(t).Sold != 1 {
		t.Fatal("late event changed a final order")
	}
}

func TestProcessEdgeCases(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	if err := e.w.Process(ctx, CheckoutCmd{}); !errors.Is(err, ErrPoison) {
		t.Fatalf("invalid command: %v", err)
	}
	// Hold gone (sale reset): FAILED, no PSP call.
	cmd := CheckoutCmd{OrderID: "o-x", HoldID: "h-x", UserID: "u", ItemID: "item", Qty: 1}
	if err := e.w.Process(ctx, cmd); err != nil || e.status(t, "o-x").Reason != "HOLD_MISSING" || e.psp.charges != 0 {
		t.Fatalf("hold missing: %v", err)
	}
	// Start fails for a customer-action payment: FAILED and released.
	e.psp.startErr = payments.ErrPSPUnavailable
	c2 := e.hold(t, "u2")
	c2.Method = "upi"
	if err := e.w.Process(ctx, c2); err != nil || e.status(t, c2.OrderID).Status != Failed || e.counts(t).Available != 10 {
		t.Fatalf("start failed: %v", err)
	}
}

func TestApplyPaymentEarlyAndUnknown(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "payment-result")
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if err := e.w.ApplyPayment(ctx, payments.Event{OrderID: "o-unknown", Result: Authorised, At: now}); err == nil {
		t.Fatal("a fresh result for an order not written yet must be retried")
	}
	if err := e.w.ApplyPayment(ctx, payments.Event{OrderID: "o-unknown", Result: Authorised, At: "2000-01-01T00:00:00Z"}); err != nil {
		t.Fatal("an old result for an unknown order is dropped")
	}
	if err := e.w.ApplyPayment(ctx, payments.Event{OrderID: "o", Result: "BOGUS"}); !errors.Is(err, ErrPoison) {
		t.Fatal("unknown result is poison")
	}
}

// ---- retries and dead letters ----

func rec(topic string, v any) *kgo.Record {
	b, _ := json.Marshal(v)
	if s, ok := v.(string); ok {
		b = []byte(s)
	}
	return &kgo.Record{Topic: topic, Key: []byte("k"), Value: b}
}

func TestHandleDeadLetters(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name    string
		group   string
		record  func(e *env) *kgo.Record
		dlq     string
		outcome func(e *env, t *testing.T)
	}{
		{"unparsable checkout", "checkout", func(*env) *kgo.Record { return rec(CheckoutTopic, "{") }, CheckoutDLQ, nil},
		{"invalid checkout", "checkout", func(*env) *kgo.Record { return rec(CheckoutTopic, CheckoutCmd{OrderID: "o-bad"}) }, CheckoutDLQ, nil},
		{"unparsable result", "payment-result", func(*env) *kgo.Record { return rec(PaymentTopic, "{") }, PaymentDLQ, nil},
		{"result without order", "payment-result", func(*env) *kgo.Record { return rec(PaymentTopic, payments.Event{Result: Authorised}) }, PaymentDLQ, nil},
		{"unknown result keeps the hold", "payment-result", func(e *env) *kgo.Record {
			c := e.hold(t, "u9")
			c.Method = "card_otp"
			_ = setupWorkerFor(e, "checkout").Process(ctx, c)
			return rec(PaymentTopic, payments.Event{OrderID: c.OrderID, Result: "BOGUS"})
		}, PaymentDLQ, func(e *env, t *testing.T) {
			if c := e.counts(t); c.Held != 1 {
				t.Fatalf("hold released: %+v", c)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := setup(t, tt.group)
			e.w.Handle(telemetry.WithTrace(ctx, "tr-1"), tt.record(e))
			if got := e.prod.topics(); len(got) == 0 || got[len(got)-1] != tt.dlq {
				t.Fatalf("produced %v, want %s", got, tt.dlq)
			}
			if tt.outcome != nil {
				tt.outcome(e, t)
			}
		})
	}
}

func setupWorkerFor(e *env, group string) *Worker {
	w := NewWorker(Groups[group], e.w.cfg, e.inv, e.repo, e.view, e.psp, e.prod, telemetry.NewJourney("t"))
	w.sleep = func(context.Context, time.Duration) bool { return true }
	return w
}

func TestSettleDeadLetter(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	// No order row: no payment started → hold released.
	c1 := e.hold(t, "u1")
	if got := e.w.settleDeadLetter(ctx, CheckoutTopic, c1.OrderID, c1.HoldID); !strings.Contains(got, "hold released") {
		t.Fatal(got)
	}
	// PENDING with a payment started → NEEDS_REVIEW, hold kept.
	c2 := e.hold(t, "u2")
	_, _ = e.repo.Insert(ctx, c2, "")
	_ = e.repo.MarkPaymentStarted(ctx, c2.OrderID)
	if got := e.w.settleDeadLetter(ctx, CheckoutTopic, c2.OrderID, c2.HoldID); !strings.Contains(got, "NEEDS_REVIEW") || e.counts(t).Held != 1 {
		t.Fatal(got)
	}
	// PENDING without payment → FAILED and released.
	c3 := e.hold(t, "u3")
	_, _ = e.repo.Insert(ctx, c3, "")
	if got := e.w.settleDeadLetter(ctx, CheckoutTopic, c3.OrderID, c3.HoldID); !strings.Contains(got, "FAILED") || e.status(t, c3.OrderID).Status != Failed {
		t.Fatal(got)
	}
	// Already confirmed: nothing released.
	c4 := e.hold(t, "u4")
	_ = e.w.Process(ctx, c4)
	if got := e.w.settleDeadLetter(ctx, CheckoutTopic, c4.OrderID, c4.HoldID); !strings.Contains(got, "nothing released") {
		t.Fatal(got)
	}
	if got := e.w.settleDeadLetter(ctx, PaymentTopic, "o-none", ""); !strings.Contains(got, "nothing to change") {
		t.Fatal(got)
	}
	if got := e.w.settleDeadLetter(ctx, CheckoutTopic, "o-none", ""); !strings.Contains(got, "no hold") {
		t.Fatal(got)
	}
}

func TestHandleRetriesTemporaryErrors(t *testing.T) {
	e := setup(t, "checkout")
	cmd := e.hold(t, "u1")
	e.pg.Close() // every database call now fails: temporary, retried, then dead-lettered
	e.w.Handle(context.Background(), rec(CheckoutTopic, cmd))
	if got := e.prod.topics(); len(got) != 1 || got[0] != CheckoutDLQ {
		t.Fatalf("produced %v", got)
	}
	if !strings.Contains(e.w.settleDeadLetter(context.Background(), CheckoutTopic, cmd.OrderID, cmd.HoldID), "unknown") {
		t.Fatal("unknown order state must keep the hold")
	}
}

// ---- jobs ----

func TestSweepExpiresOverdueActions(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	cmd := e.hold(t, "u1")
	cmd.Method = "upi"
	_ = e.w.Process(ctx, cmd)
	_, _ = e.pg.Exec(ctx, `UPDATE orders SET action_deadline = now() - interval '1 second'`)
	e.w.Sweep(ctx)
	got := e.prod.recs
	if len(got) != 1 || got[0].Topic != PaymentTopic || !strings.Contains(string(got[0].Value), Expired) {
		t.Fatalf("records %v", got)
	}
	byStatus, units, err := e.repo.Summary(ctx)
	if err != nil || byStatus[Pending] != 1 || units != 0 {
		t.Fatalf("summary %v %d %v", byStatus, units, err)
	}
	if ok, _ := e.repo.MarkNeedsReview(ctx, cmd.OrderID); !ok {
		t.Fatal("mark review")
	}
	e.prod.recs = nil
	e.w.Sweep(ctx)
	if len(e.prod.recs) != 0 {
		t.Fatal("orders under review are left for a person")
	}
	_ = e.repo.Truncate(ctx)
	e.pg.Close()
	e.w.Sweep(ctx)
	if _, _, err := e.repo.Summary(ctx); err == nil {
		t.Fatal("closed pool")
	}
}

func TestRunConsumesAndLagIsReported(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := setup(t, "checkout")
	brokers := testkit.Kafka(t)
	prod, err := kafka.NewClient(ctx, brokers, Topics(1))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	cmd := e.hold(t, "u1")
	b, _ := json.Marshal(cmd)
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: CheckoutTopic, Key: []byte(cmd.OrderID), Value: b}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	cl, err := kafka.NewClient(ctx, brokers, nil, kgo.ConsumerGroup(Groups["checkout"].Name), kgo.ConsumeTopics(CheckoutTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { e.w.Run(ctx, cl); close(done) }()
	adm := kadm.NewClient(prod)
	for {
		if l, err := adm.Lag(ctx, Groups["checkout"].Name); err == nil && l[Groups["checkout"].Name].Lag.Total() == 0 &&
			e.status(t, cmd.OrderID).Status == Confirmed {
			break
		}
	}
	ReportLag(ctx, adm)
	ClearLag()
	cancel()
	cl.Close()
	<-done
}

func TestLeaseRunsInOneHolder(t *testing.T) {
	_, rdb := testkit.Redis(t)
	ctx, cancel := context.WithCancel(context.Background())
	runs := make(chan string, 10)
	lost := make(chan struct{}, 1)
	go Lease(ctx, rdb, "job", time.Millisecond, func(context.Context) {
		select {
		case runs <- "a":
		default:
		}
		_ = rdb.Set(context.Background(), "lease:job", "someone-else", time.Minute).Err() // lose it
	}, func() { lost <- struct{}{} })
	<-runs
	<-lost
	cancel()
}

// ---- purchase-service routes ----

func TestCheckoutAPI(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	api := NewAPI(e.inv, e.prod, e.view, telemetry.NewJourney("test"))
	_, h1, _ := e.inv.Reserve(ctx, "u1", 1, "k1", "h-1")
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/orders", api.Checkout)
	mux.HandleFunc("GET /v1/orders/{order_id}", api.GetOrder)
	mux.HandleFunc("GET /v1/orders", api.ListOrders)
	do := func(method, target, body, user string) (int, string) {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		req = req.WithContext(identity.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		return rr.Code, rr.Body.String()
	}
	tests := []struct {
		name, body, user string
		prodErr          error
		want             int
	}{
		{"bad body", `{`, "u1", nil, 400},
		{"bad method", `{"hold_id":"` + h1 + `","payment_method":"cash"}`, "u1", nil, 400},
		{"not yours", `{"hold_id":"` + h1 + `"}`, "u2", nil, 403},
		{"kafka down: hold back to HELD", `{"hold_id":"` + h1 + `"}`, "u1", errors.New("down"), 503},
		{"accepted", `{"hold_id":"` + h1 + `"}`, "u1", nil, 202},
		{"replay", `{"hold_id":"` + h1 + `"}`, "u1", nil, 202},
		{"expired", `{"hold_id":"h-gone"}`, "u1", nil, 410},
	}
	for _, tt := range tests {
		e.prod.err = tt.prodErr
		if got, body := do("POST", "/v1/orders", tt.body, tt.user); got != tt.want {
			t.Fatalf("%s: %d %s", tt.name, got, body)
		}
	}
	if len(e.prod.recs) != 1 {
		t.Fatalf("published %d", len(e.prod.recs))
	}
	order := OrderIDFor(h1)
	for _, tt := range []struct {
		name, target, user string
		code               int
		contains           string
	}{
		{"own order", "/v1/orders/" + order, "u1", 200, "ACCEPTED"},
		{"someone else's order", "/v1/orders/" + order, "u2", 403, "NOT_YOUR_ORDER"},
		{"unknown order", "/v1/orders/o-none", "u1", 404, ""},
		{"my orders", "/v1/orders", "u1", 200, order},
		{"no orders", "/v1/orders", "u2", 200, `"orders":[]`},
	} {
		if code, body := do("GET", tt.target, "", tt.user); code != tt.code || !strings.Contains(body, tt.contains) {
			t.Fatalf("%s: %d %s", tt.name, code, body)
		}
	}
	// The user index is idempotent and survives concurrent appends.
	_ = e.view.AddToUser(ctx, "u1", order)
	_ = e.view.AddToUser(ctx, "u1", "o-2")
	if ids, _ := e.view.OfUser(ctx, "u1"); len(ids) != 2 {
		t.Fatalf("ids %v", ids)
	}
	e.ddb.Fail = testkit.ErrDown
	for _, target := range []string{"/v1/orders/" + order, "/v1/orders"} {
		if code, _ := do("GET", target, "", "u1"); code != 503 {
			t.Fatalf("%s with read model down: %d", target, code)
		}
	}
	if e.view.AddToUser(ctx, "u1", "o-3") == nil {
		t.Fatal("AddToUser with store down")
	}
}

func TestCheckoutPauseWaitsBeforeThePSP(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	calls := 0
	e.w.PauseWith(func(context.Context) bool { calls++; return calls < 2 }) // on for the first check only
	cmd := e.hold(t, "u1")
	if err := e.w.Process(ctx, cmd); err != nil || e.status(t, cmd.OrderID).Status != Confirmed || calls < 2 {
		t.Fatalf("err %v, calls %d", err, calls)
	}
	// While paused, the sweeper enforces no deadline.
	c2 := e.hold(t, "u2")
	c2.Method = "upi"
	e.w.PauseWith(func(context.Context) bool { return false })
	_ = e.w.Process(ctx, c2)
	_, _ = e.pg.Exec(ctx, `UPDATE orders SET action_deadline = now() - interval '1 second' WHERE order_id=$1`, c2.OrderID)
	e.prod.recs = nil
	e.w.PauseWith(func(context.Context) bool { return true })
	e.w.Sweep(ctx)
	if len(e.prod.recs) != 0 {
		t.Fatal("sweeper ran while checkout.pause is on")
	}
	// A shutdown while paused stops the wait.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	c3 := e.hold(t, "u3")
	if err := e.w.Process(cctx, c3); err == nil {
		t.Fatal("cancelled wait must return an error")
	}
}

func TestReconciler(t *testing.T) {
	ctx := context.Background()
	e := setup(t, "checkout")
	_, rdb := testkit.Redis(t)
	inv := inventory.NewStore(rdb, "item", time.Minute, 5)
	_ = inv.Reset(ctx, 10)
	r := NewReconciler(inv, e.repo, rdb)
	if got := r.Run(ctx); got[CheckOversold]+got[CheckPaidNoOrder]+got[CheckChargedTwice]+got[CheckHoldsPastExpiry]+got[CheckStuckOrders] != 0 {
		t.Fatalf("clean state: %v", got)
	}
	// A confirmed order in PostgreSQL, a PSP payment for it, one for an order that does
	// not exist, one charged twice, a hold the reaper missed, and an order stuck past its deadline.
	confirmed := CheckoutCmd{OrderID: "o-ok", HoldID: "h-ok", UserID: "u", ItemID: "item", Qty: 11}
	_, _ = e.repo.Insert(ctx, confirmed, "")
	_ = e.repo.Finish(ctx, "o-ok", Confirmed, "", "p")
	old := time.Now().Add(-PaidNoOrderAfter - time.Minute).UnixMilli()
	rdb.HSet(ctx, payments.LedgerPrefix+"o-ok", "result", payments.Paid, "at", old, "charges", 1)
	rdb.HSet(ctx, payments.LedgerPrefix+"o-ghost", "result", payments.Paid, "at", old, "charges", 2)
	rdb.HSet(ctx, payments.LedgerPrefix+"o-new", "result", payments.Paid, "at", time.Now().UnixMilli(), "charges", 1)
	_, _, _ = inv.Reserve(ctx, "u1", 1, "k", "h-late")
	rdb.ZAdd(ctx, inventory.ExpiryKey, redis.Z{Score: float64(old), Member: "h-late"})
	stuck := CheckoutCmd{OrderID: "o-stuck", HoldID: "h-stuck", UserID: "u", ItemID: "item", Qty: 1}
	_, _ = e.repo.Insert(ctx, stuck, "")
	_, _ = e.pg.Exec(ctx, `UPDATE orders SET payment_state='UNKNOWN', action_deadline = now() - interval '2 minutes' WHERE order_id='o-stuck'`)
	got := r.Run(ctx)
	want := map[string]int{CheckOversold: 1, CheckPaidNoOrder: 1, CheckChargedTwice: 1, CheckHoldsPastExpiry: 1, CheckStuckOrders: 1}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %d, want %d", k, got[k], v)
		}
	}
	ClearFindings()
	e.pg.Close()
	if got := r.Run(ctx); len(got) != 1 || got[CheckHoldsPastExpiry] != 1 {
		t.Fatalf("with PostgreSQL down only the Redis checks report: %v", got)
	}
}

// fakePoller hands out one batch, then waits for the signal like a real poll.
type fakePoller struct {
	mu        sync.Mutex
	batch     []*kgo.Record
	committed []*kgo.Record
}

func (f *fakePoller) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	f.mu.Lock()
	b := f.batch
	f.batch = nil
	f.mu.Unlock()
	if b == nil {
		<-ctx.Done()
		return kgo.Fetches{}
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: CheckoutTopic, Partitions: []kgo.FetchPartition{{Records: b}}}}}}
}

func (f *fakePoller) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	if ctx.Err() != nil {
		return ctx.Err() // a cancelled context would lose the commit
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = append(f.committed, rs...)
	return nil
}

func dlqRecords(e *env) int {
	e.prod.mu.Lock()
	defer e.prod.mu.Unlock()
	n := 0
	for _, r := range e.prod.recs {
		if r.Topic == CheckoutDLQ || r.Topic == PaymentDLQ {
			n++
		}
	}
	return n
}

func TestShutdownFinishesInFlightAndCommits(t *testing.T) {
	e := setup(t, "checkout")
	e.w.cfg.Concurrency = 1
	e.w.cfg.ShutdownGrace = time.Minute
	r1, r2 := rec(CheckoutTopic, e.hold(t, "u1")), rec(CheckoutTopic, e.hold(t, "u2"))
	r1.Offset, r2.Offset = 10, 11
	charging, release := make(chan struct{}), make(chan struct{})
	e.psp.block = func(ctx context.Context) error {
		close(charging)
		<-release
		return ctx.Err() // the signal must not have cancelled the handler's context
	}
	cl := &fakePoller{batch: []*kgo.Record{r1, r2}}
	sig, signal := context.WithCancel(context.Background())
	ran := make(chan struct{})
	go func() { e.w.Run(sig, cl); close(ran) }()
	<-charging
	signal() // SIGTERM with r1 in flight and r2 not started
	close(release)
	<-ran
	var o CheckoutCmd
	_ = json.Unmarshal(r1.Value, &o)
	if got := e.status(t, o.OrderID).Status; got != Confirmed {
		t.Fatalf("in-flight order: %s, want CONFIRMED", got)
	}
	if len(cl.committed) != 1 || cl.committed[0].Offset != 10 {
		t.Fatalf("committed %v, want offset 10 only (r2 was never started)", cl.committed)
	}
	if dlqRecords(e) != 0 {
		t.Fatal("dead-lettered at shutdown")
	}
}

func TestShutdownAbandonsRecordPastDeadline(t *testing.T) {
	e := setup(t, "checkout")
	e.w.cfg.ShutdownGrace = 20 * time.Millisecond
	r1 := rec(CheckoutTopic, e.hold(t, "u1"))
	charging := make(chan struct{})
	e.psp.block = func(ctx context.Context) error { close(charging); <-ctx.Done(); return ctx.Err() }
	cl := &fakePoller{batch: []*kgo.Record{r1}}
	sig, signal := context.WithCancel(context.Background())
	ran := make(chan struct{})
	go func() { e.w.Run(sig, cl); close(ran) }()
	<-charging
	signal()
	<-ran // returns after the 20 ms grace
	if len(cl.committed) != 0 || dlqRecords(e) != 0 {
		t.Fatalf("committed %d, dead-lettered %d: want neither", len(cl.committed), dlqRecords(e))
	}
}

func TestShutdownInterruptsBackoff(t *testing.T) {
	e := setup(t, "payment-result")
	w := setupWorkerFor(e, "payment-result")
	w.cfg.RetryMax, w.cfg.RetryFor = 10, time.Hour
	inBackoff := make(chan struct{}, 1)
	w.sleep = func(ctx context.Context, d time.Duration) bool {
		inBackoff <- struct{}{}
		return wait(ctx, d) // a real backoff of a second or more
	}
	ev := payments.Event{OrderID: "o-not-yet", Result: Authorised, At: time.Now().UTC().Format(time.RFC3339Nano)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool)
	go func() { done <- w.Handle(ctx, rec(PaymentTopic, ev)) }()
	<-inBackoff
	cancel()
	if <-done {
		t.Fatal("a record interrupted in backoff must not count as finished")
	}
	if dlqRecords(e) != 0 {
		t.Fatal("dead-lettered at shutdown")
	}
	if wait(context.Background(), time.Millisecond) != true {
		t.Fatal("wait")
	}
}

func TestFinishedNeverSkipsAnUnfinishedRecord(t *testing.T) {
	r := func(p int32, off int64) *kgo.Record { return &kgo.Record{Topic: "t", Partition: p, Offset: off} }
	recs := []*kgo.Record{r(0, 1), r(0, 2), r(0, 3), r(1, 1), r(1, 2), r(2, 1)}
	got := Finished(recs, []bool{true, false, true, true, true, false})
	offs := map[int32]int64{}
	for _, x := range got {
		offs[x.Partition] = x.Offset
	}
	if len(offs) != 2 || offs[0] != 1 || offs[1] != 2 {
		t.Fatalf("got %v, want p0@1 and p1@2", offs)
	}
}
