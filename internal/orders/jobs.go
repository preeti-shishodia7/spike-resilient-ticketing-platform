package orders

import (
	"context"
	"encoding/json"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/payments"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

var consumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "kafka_consumer_lag", Help: "Records not yet processed, per worker consumer group."}, []string{"group"})

// Sweep closes overdue parked payments: webhooks are not trusted to arrive. A parked payment past its deadline is
// closed by publishing EXPIRED to payment.events, like any other result. Orders marked
// NEEDS_REVIEW are left for a person.
func (w *Worker) Sweep(ctx context.Context) {
	if w.paused(ctx) {
		return // checkout.pause: deadlines are not enforced while payments are paused
	}
	w.resolveUnknown(ctx)
	due, err := w.repo.DueActions(ctx, 200)
	if err != nil {
		return
	}
	for _, d := range due {
		tctx := telemetry.WithTrace(ctx, d.Trace)
		b, _ := json.Marshal(payments.Event{OrderID: d.OrderID, Result: Expired, At: time.Now().UTC().Format(time.RFC3339)})
		err := w.prod.ProduceSync(tctx, &kgo.Record{Topic: PaymentTopic, Key: []byte(d.OrderID), Value: b, Headers: telemetry.KafkaHeaders(tctx)}).FirstErr()
		w.journey.RecAs(tctx, "deadline sweeper", "deadline passed", "kafka", PaymentTopic, "produce EXPIRED", map[string]string{"order_id": d.OrderID}, telemetry.Result(err, "ok"), time.Time{})
	}
}

// ReportLag publishes the lag of both worker groups.
func ReportLag(ctx context.Context, adm *kadm.Client) {
	for _, g := range Groups {
		lags, err := adm.Lag(ctx, g.Name)
		if err != nil {
			continue
		}
		l, ok := lags[g.Name]
		if !ok {
			continue
		}
		// Only partitions the group has committed on: a partition it has not consumed
		// yet would otherwise count its whole history as lag.
		var total int64
		for _, parts := range l.Lag {
			for _, m := range parts {
				if m.Commit.At >= 0 && m.Lag > 0 {
					total += m.Lag
				}
			}
		}
		consumerLag.WithLabelValues(g.Name).Set(float64(total))
	}
}

// ClearLag drops this pod's lag series (another pod reports now).
func ClearLag() { consumerLag.Reset() }

// Lease runs fn every period in at most one pod of all that call it with the same
// name: a Redis lease (SET NX, renewed by its holder). onLost runs when this pod loses it.
func Lease(ctx context.Context, rdb *redis.Client, name string, every time.Duration, fn func(context.Context), onLost func()) {
	key, me := "lease:"+name, httpx.NewID()
	held := false
	for ctx.Err() == nil {
		ok, _ := rdb.SetNX(ctx, key, me, 3*every).Result()
		if !ok {
			if v, _ := rdb.Get(ctx, key).Result(); v == me {
				ok = rdb.PExpire(ctx, key, 3*every).Err() == nil
			}
		}
		if held && !ok && onLost != nil {
			onLost()
		}
		held = ok
		if ok {
			fn(ctx)
		}
		select {
		case <-ctx.Done():
		case <-time.After(every):
		}
	}
}

// resolveUnknown asks the PSP about every payment whose outcome is unknown. A known
// answer is published to payment.events like any other result; still unknown past the
// deadline flags the order NEEDS_REVIEW and keeps the hold (a person decides).
func (w *Worker) resolveUnknown(ctx context.Context) {
	list, err := w.repo.UnknownPayments(ctx, 200)
	if err != nil {
		return
	}
	for _, u := range list {
		tctx := telemetry.WithTrace(ctx, u.Trace)
		ids := map[string]string{"order_id": u.OrderID, "hold_id": u.HoldID}
		res, err := w.psp.Status(tctx, u.OrderID)
		if err != nil {
			if u.Overdue {
				if ok, _ := w.repo.MarkNeedsReview(tctx, u.OrderID); ok {
					_ = w.view.Put(tctx, u.OrderID, map[string]string{"status": Pending, "payment": PayUnknown, "user_id": u.UserID, "reason": "NEEDS_REVIEW"})
					w.journey.RecAs(tctx, "deadline sweeper", "still unknown at deadline", "postgres", "orders", "reason → NEEDS_REVIEW", ids, "hold kept", time.Time{})
				}
			}
			continue
		}
		ev := payments.Event{OrderID: u.OrderID, Result: map[string]string{payments.Paid: Authorised, payments.Declined: Declined}[res],
			At: time.Now().UTC().Format(time.RFC3339Nano)}
		if ev.Result == "" {
			ev.Result = NoPaymentResult
		}
		if res == payments.Paid {
			ev.PSPRef = "psp_" + u.OrderID
		}
		b, _ := json.Marshal(ev)
		err = w.prod.ProduceSync(tctx, &kgo.Record{Topic: PaymentTopic, Key: []byte(u.OrderID), Value: b, Headers: telemetry.KafkaHeaders(tctx)}).FirstErr()
		w.journey.RecAs(tctx, "deadline sweeper", "unknown resolved", "kafka", PaymentTopic, "produce "+ev.Result, ids, telemetry.Result(err, "ok"), time.Time{})
	}
}
