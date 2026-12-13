package orders

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/payments"
	"ticketing/internal/platform/telemetry"
)

// The "PSP timed out: did the customer pay?" path, end to end with the fakes: checkout
// worker → UNKNOWN → deadline sweeper (resolveUnknown) → payment.events → payment-result worker.
func TestUnknownPaymentOutcome(t *testing.T) {
	const stock = 10
	tests := []struct {
		name       string
		answer     string // what the PSP status query says once the sweeper asks
		statusFail error  // or: the status query itself fails
		overdue    bool   // the payment deadline has passed when the sweeper runs
		wantStatus string // order status at the end
		wantReason string
		wantPay    string // read-model payment field ("" = not checked)
		sold, held int
	}{
		{name: "paid: confirmed once, units sold, hold removed", answer: payments.Paid,
			wantStatus: Confirmed, sold: 1, held: 0},
		{name: "not paid: failed, units back in the pool once", answer: payments.NoPayment,
			wantStatus: Failed, wantReason: "PSP_UNAVAILABLE", sold: 0, held: 0},
		{name: "declined: failed, units back in the pool once", answer: payments.Declined,
			wantStatus: Failed, wantReason: "PSP_DECLINED", sold: 0, held: 0},
		{name: "still unknown before the deadline: nothing changes, asked again later",
			wantStatus: Pending, wantPay: PayUnknown, sold: 0, held: 1},
		{name: "still unknown after the deadline: NEEDS_REVIEW, hold kept", overdue: true,
			wantStatus: Pending, wantReason: "NEEDS_REVIEW", wantPay: PayUnknown, sold: 0, held: 1},
		{name: "status query fails, temporary: nothing released or charged", statusFail: payments.ErrUnknown,
			wantStatus: Pending, wantPay: PayUnknown, sold: 0, held: 1},
		{name: "status query fails, permanent: nothing released or charged", statusFail: payments.ErrPSPUnavailable,
			wantStatus: Pending, wantPay: PayUnknown, sold: 0, held: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			e := setup(t, "checkout")
			cmd := e.hold(t, "u1")

			// 1. The charge times out and the immediate status query has no answer either.
			e.psp.chargeErr = payments.ErrUnknown
			if err := e.w.Process(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			st := e.status(t, cmd.OrderID)
			if st.Status != Pending || st.PayState != PayUnknown {
				t.Fatalf("after timeout: %+v", st)
			}
			var deadlineSet bool
			_ = e.pg.QueryRow(ctx, `SELECT action_deadline IS NOT NULL FROM orders WHERE order_id=$1`, cmd.OrderID).Scan(&deadlineSet)
			if v, _ := e.view.Get(ctx, cmd.OrderID); !deadlineSet || v["payment"] != PayUnknown || v["action_deadline"] == "" {
				t.Fatalf("UNKNOWN needs a deadline (db %v) and must show in the read model: %v", deadlineSet, v)
			}
			if c := e.counts(t); c.Held != 1 || !c.Balanced() {
				t.Fatalf("hold must be kept: %+v", c)
			}
			if got := e.prod.topics(); len(got) != 0 {
				t.Fatalf("nothing may be dead-lettered or published: %v", got)
			}

			// 2. Redelivery of the same command while UNKNOWN: no PSP call at all.
			charges, queries := e.psp.charges, e.psp.queries
			if err := e.w.Process(ctx, cmd); err != nil || e.psp.charges != charges || e.psp.queries != queries {
				t.Fatalf("redelivery called the PSP: err %v, charges %d→%d, queries %d→%d", err, charges, e.psp.charges, queries, e.psp.queries)
			}

			// 3. The sweeper asks the PSP.
			e.psp.status, e.psp.statusFail = tt.answer, tt.statusFail
			if tt.overdue {
				if _, err := e.pg.Exec(ctx, `UPDATE orders SET action_deadline = now() - interval '1 second' WHERE order_id=$1`, cmd.OrderID); err != nil {
					t.Fatal(err)
				}
			}
			e.w.resolveUnknown(ctx)
			results := setupWorkerFor(e, "payment-result")
			for _, r := range e.prod.recs {
				if r.Topic != PaymentTopic {
					t.Fatalf("sweeper published to %s", r.Topic)
				}
				// Delivered twice: the result must apply exactly once.
				results.Handle(telemetry.WithTrace(ctx, "tr-u"), r)
				results.Handle(telemetry.WithTrace(ctx, "tr-u"), r)
			}
			if known := tt.answer != "" && tt.statusFail == nil; known != (len(e.prod.recs) == 1) {
				t.Fatalf("published %d results for answer %q", len(e.prod.recs), tt.answer)
			}
			if tt.wantStatus == Pending && !tt.overdue {
				before := e.psp.queries
				e.w.resolveUnknown(ctx) // a later sweep asks again
				if e.psp.queries != before+1 || e.status(t, cmd.OrderID).Status != Pending {
					t.Fatalf("not asked again: queries %d→%d", before, e.psp.queries)
				}
			}

			// 4. Every case: stock balances, at most one charge, read model shows the end state.
			st = e.status(t, cmd.OrderID)
			if st.Status != tt.wantStatus || st.Reason != tt.wantReason {
				t.Fatalf("order %+v, want %s %s", st, tt.wantStatus, tt.wantReason)
			}
			c := e.counts(t)
			if c.Sold != tt.sold || c.Held != tt.held || c.Sold+c.Held+c.Available != stock || !c.Balanced() {
				t.Fatalf("counts %+v", c)
			}
			if e.psp.charges > 1 {
				t.Fatalf("charged %d times", e.psp.charges)
			}
			v, _ := e.view.Get(ctx, cmd.OrderID)
			if v["status"] != tt.wantStatus || (tt.wantPay != "" && v["payment"] != tt.wantPay) ||
				(tt.wantReason == "NEEDS_REVIEW" && v["reason"] != "NEEDS_REVIEW") {
				t.Fatalf("read model %v", v)
			}
		})
	}
}

// statusErr maps a status-query answer to the charge result it stands for: only "paid"
// is success; "declined" is a decline; anything else means no money moved.
func TestStatusErr(t *testing.T) {
	for answer, want := range map[string]error{
		payments.Paid: nil, payments.Declined: payments.ErrDeclined,
		payments.NoPayment: payments.ErrPSPUnavailable, "SOMETHING_NEW": payments.ErrPSPUnavailable,
	} {
		if got := statusErr(answer); !errors.Is(got, want) || (want == nil) != (got == nil) {
			t.Errorf("%s: %v, want %v", answer, got, want)
		}
	}
}

func TestGroupOfAndLagWithoutBroker(t *testing.T) {
	if g := groupOf("some.other.topic"); g.Topic != "some.other.topic" || g.Name != "" {
		t.Fatalf("unknown topic: %+v", g)
	}
	// An unreachable broker: the lag report skips the group and does not panic or block.
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	ReportLag(ctx, kadm.NewClient(cl))
}
