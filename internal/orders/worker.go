package orders

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"ticketing/internal/inventory"
	"ticketing/internal/payments"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/retry"
	"ticketing/internal/platform/telemetry"
)

var (
	ordersTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "orders_total", Help: "Order outcomes in the worker."}, []string{"result"})
	deadLettered = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dead_lettered_total", Help: "Messages parked on a dead-letter topic, by source topic."}, []string{"topic"})
	recordAge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_consumer_record_age_seconds", Help: "Age of the oldest record in the last poll, per consumer group."}, []string{"group"})
	unknownPayments = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payments_unknown_total", Help: "PSP charges whose outcome was unknown after the status query."})
)

// PSP is the payment provider as the checkout workers see it.
type PSP interface {
	Charge(ctx context.Context, key string) (string, error)
	Status(ctx context.Context, key string) (string, error)
	Start(ctx context.Context, key string) error
}

// Group describes one worker group: its topic, consumer group and dead-letter topic.
type Group struct{ Topic, Name, Service, DLQ string }

// Groups are the two worker groups (docs/02 §2.5): checkout workers wait on the PSP;
// payment-result workers apply one transaction per result, so a slow PSP cannot delay
// confirmations.
var Groups = map[string]Group{
	"checkout":       {CheckoutTopic, "checkout-workers", "order-worker", CheckoutDLQ},
	"payment-result": {PaymentTopic, "payment-result-workers", "payment-result-worker", PaymentDLQ},
}

func groupOf(topic string) Group {
	for _, g := range Groups {
		if g.Topic == topic {
			return g
		}
	}
	return Group{Topic: topic}
}

// WorkerConfig holds the worker's limits.
type WorkerConfig struct {
	RetryMax       int           // temporary errors: retries before dead-lettering
	RetryFor       time.Duration // and the total time allowed for them
	Concurrency    int           // messages in flight per consumer
	ActionDeadline time.Duration // how long a customer has at the bank page
	ShutdownGrace  time.Duration // after the signal, how long in-flight records get (WORKER_SHUTDOWN_SEC)
}

// Worker consumes one topic. Offsets are committed only for records fully processed:
// at-least-once delivery, made exactly-once in effect by idempotent steps.
type Worker struct {
	group   Group
	cfg     WorkerConfig
	inv     *inventory.Store
	repo    *Repo
	view    *ReadModel
	psp     PSP
	prod    Producer
	journey *telemetry.Journey
	sleep   func(context.Context, time.Duration) bool // waits; false if ctx ended first
	paused  func(context.Context) bool                // the checkout.pause kill switch
}

// PauseWith sets the checkout.pause switch: while it is on, no new payment starts (the
// worker waits before calling the PSP) and payment deadlines are not enforced.
func (w *Worker) PauseWith(paused func(context.Context) bool) { w.paused = paused }

// waitWhilePaused blocks while checkout.pause is on; false if ctx ended first.
func (w *Worker) waitWhilePaused(ctx context.Context, orderID string) bool {
	for first := true; w.paused(ctx); first = false {
		if first {
			slog.InfoContext(ctx, "checkout.pause: payment waiting", "order", orderID)
			trace.SpanFromContext(ctx).AddEvent("checkout.pause: waiting", trace.WithAttributes(attribute.String("ticketing.switch", "checkout.pause")))
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(time.Second):
		}
	}
	return true
}

// NewWorker returns a worker for group g.
func NewWorker(g Group, cfg WorkerConfig, inv *inventory.Store, repo *Repo, view *ReadModel, psp PSP, prod Producer, journey *telemetry.Journey) *Worker {
	deadLettered.WithLabelValues(g.Topic).Add(0) // the series exists from the start, so rate() shows the first one
	return &Worker{group: g, cfg: cfg, inv: inv, repo: repo, view: view, psp: psp, prod: prod, journey: journey, sleep: wait,
		paused: func(context.Context) bool { return false }}
}

// Poller is the part of a Kafka consumer the worker uses.
type Poller interface {
	PollRecords(ctx context.Context, n int) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
}

// wait sleeps for d; false if ctx ended first.
func wait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Run polls until sig ends, then shuts down in order:
//  1. it stops polling and starts no new record; handlers keep their own context;
//  2. records in flight get ShutdownGrace to finish, then their context is cancelled:
//     they stop where they are, uncommitted, and are redelivered (safe: idempotent steps;
//     never dead-lettered for it);
//  3. the offsets of what finished are committed with a context the signal does not cancel.
//
// The caller then closes the client, which leaves the group.
func (w *Worker) Run(sig context.Context, cl Poller) {
	work, cancel := context.WithCancel(context.WithoutCancel(sig))
	defer cancel()
	stopTimer := context.AfterFunc(sig, func() {
		slog.Info("shutdown", "step", "stop polling: in-flight records finish or are abandoned", "group", w.group.Name, "grace_sec", w.cfg.ShutdownGrace.Seconds())
		time.AfterFunc(w.cfg.ShutdownGrace, cancel)
	})
	defer stopTimer()
	for sig.Err() == nil {
		fetches := cl.PollRecords(sig, 1000)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			if sig.Err() == nil {
				slog.Warn("fetch", "topic", t, "partition", p, "err", err)
			}
		})
		recs := fetches.Records()
		age := 0.0 // how long the oldest record of this poll waited: consumer lag as time
		for _, r := range recs {
			age = max(age, time.Since(r.Timestamp).Seconds())
		}
		recordAge.WithLabelValues(w.group.Name).Set(age)
		done := w.Batch(sig, work, recs)
		if fin := Finished(recs, done); len(fin) > 0 {
			cctx, c := context.WithTimeout(context.WithoutCancel(sig), 5*time.Second)
			if err := cl.CommitRecords(cctx, fin...); err != nil {
				slog.Warn("commit", "err", err)
			}
			c()
		}
	}
	slog.Info("shutdown", "step", "offsets of finished records committed", "group", w.group.Name)
}

// Batch handles records concurrently (at most Concurrency at once) under work, and
// starts no new record once sig ends. done[i] reports whether recs[i] was finished.
func (w *Worker) Batch(sig, work context.Context, recs []*kgo.Record) []bool {
	done := make([]bool, len(recs))
	sem := make(chan struct{}, max(w.cfg.Concurrency, 1))
	var wg sync.WaitGroup
feed:
	for i, rec := range recs {
		select {
		case <-sig.Done():
			break feed
		case sem <- struct{}{}:
		}
		if sig.Err() != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			done[i] = w.Handle(work, rec)
		}()
	}
	wg.Wait()
	return done
}

// Finished returns, per partition, the last record of the unbroken run of finished
// records from the start of the batch: committing it never skips an unfinished record.
func Finished(recs []*kgo.Record, done []bool) []*kgo.Record {
	type tp struct {
		t string
		p int32
	}
	last, broken := map[tp]*kgo.Record{}, map[tp]bool{}
	for i, r := range recs {
		k := tp{r.Topic, r.Partition}
		if broken[k] {
			continue
		}
		if !done[i] {
			broken[k] = true
			continue
		}
		last[k] = r
	}
	out := make([]*kgo.Record, 0, len(last))
	for _, r := range last {
		out = append(out, r)
	}
	return out
}

// Handle processes one record: a permanent error dead-letters at once; a temporary one
// is retried in place with jittered backoff (bounded by RetryMax and RetryFor), then dead-lettered.
//
// It returns true when the record is finished (processed or dead-lettered) and false
// when ctx ended first: the record is then left uncommitted, for redelivery.
func (w *Worker) Handle(ctx context.Context, rec *kgo.Record) bool {
	ctx, span := telemetry.Consume(ctx, rec, w.group.Name)
	defer span.End()
	var cmd CheckoutCmd
	var ev payments.Event
	var fn func() error
	var err error
	if rec.Topic == PaymentTopic {
		if err = json.Unmarshal(rec.Value, &ev); err != nil {
			err = fmt.Errorf("%w: %w", ErrPoison, err)
		} else if ev.OrderID == "" {
			err = fmt.Errorf("%w: payment result without order_id", ErrPoison)
		}
		fn = func() error { return w.ApplyPayment(ctx, ev) }
	} else {
		if err = json.Unmarshal(rec.Value, &cmd); err != nil {
			err = fmt.Errorf("%w: %w", ErrPoison, err)
		}
		fn = func() error { return w.Process(ctx, cmd) }
	}
	if err != nil {
		return w.deadLetter(ctx, rec, cmd.OrderID+ev.OrderID, cmd.HoldID, err, 1)
	}
	t0 := time.Now()
	for attempt := 1; ; attempt++ {
		if err = fn(); err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false // shutting down: redelivered, never dead-lettered for it
		}
		if Decide(err, attempt, time.Since(t0), w.cfg.RetryMax, w.cfg.RetryFor) == DeadLetter {
			return w.deadLetter(ctx, rec, cmd.OrderID+ev.OrderID, cmd.HoldID, err, attempt)
		}
		slog.WarnContext(ctx, "retry", "topic", rec.Topic, "key", string(rec.Key), "attempt", attempt, "err", err)
		if !w.sleep(ctx, min(retry.Backoff(attempt, time.Second, 32*time.Second), w.cfg.RetryFor-time.Since(t0))) {
			return false // shutdown during backoff
		}
	}
}

// deadLetter parks a message on the group's dead-letter topic with error, source and
// attempt headers. Money rule (docs/02 §2.5): dead-lettering never releases units or
// refunds by itself. Units go back only if no payment was started; if one may have
// started (or we cannot tell), the order is marked NEEDS_REVIEW and its hold kept.
//
// It returns false when ctx ended before the record was parked and settled.
func (w *Worker) deadLetter(ctx context.Context, rec *kgo.Record, orderID, holdID string, cause error, attempts int) bool {
	dlq := groupOf(rec.Topic).DLQ
	hdrs := append([]kgo.RecordHeader{
		{Key: "error", Value: []byte(cause.Error())},
		{Key: "source_topic", Value: []byte(rec.Topic)},
		{Key: "source_partition", Value: []byte(strconv.Itoa(int(rec.Partition)))},
		{Key: "source_offset", Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
	}, telemetry.KafkaHeaders(ctx)...)
	start := time.Now()
	var res kgo.ProduceResults
	for attempt := 1; ; attempt++ {
		if res = w.prod.ProduceSync(ctx, &kgo.Record{Topic: dlq, Key: rec.Key, Value: rec.Value, Headers: hdrs}); res.FirstErr() == nil {
			break
		}
		if !w.sleep(ctx, retry.Backoff(attempt, 100*time.Millisecond, 3*time.Second)) {
			return false // shutdown: not parked; redelivered
		}
	}
	telemetry.Fail(ctx, cause)
	slog.ErrorContext(ctx, "dead-lettered", "topic", rec.Topic, "key", string(rec.Key), "offset", rec.Offset, "attempts", attempts, "err", cause)
	deadLettered.WithLabelValues(rec.Topic).Inc()
	r, _ := res.First()
	w.journey.Rec(ctx, "dead-letter", "kafka", kafka.Where(r, dlq), "produce", map[string]string{"key": string(rec.Key), "order_id": orderID},
		"parked: "+cause.Error(), start)
	if orderID == "" {
		return true // nothing identifiable: no order, no hold to touch
	}
	outcome := w.settleDeadLetter(ctx, rec.Topic, orderID, holdID)
	w.journey.Rec(ctx, "dead-letter outcome", "postgres", "orders", "select/update", map[string]string{"order_id": orderID}, outcome, time.Time{})
	slog.WarnContext(ctx, "dead-letter outcome", "order", orderID, "outcome", outcome)
	return ctx.Err() == nil
}

func (w *Worker) settleDeadLetter(ctx context.Context, topic, orderID, holdID string) string {
	review := func() string {
		if ok, err := w.repo.MarkNeedsReview(ctx, orderID); err == nil && !ok {
			return "no pending order: nothing to change"
		}
		return "payment may have started: hold kept, order NEEDS_REVIEW"
	}
	if topic == PaymentTopic {
		return review() // a result we could not apply: money may have moved
	}
	st, found, err := w.repo.Get(ctx, orderID)
	switch {
	case err != nil:
		return "order state unknown (" + err.Error() + "): hold kept for review"
	case !found:
		// no order row → no payment started
	case st.Status == Pending && st.PayState != "":
		return review()
	case st.Status == Pending:
		_ = w.repo.Finish(ctx, orderID, Failed, "DEAD_LETTERED", "")
	case st.Status != Failed:
		return "order is " + st.Status + ": nothing released"
	}
	_ = w.view.Put(ctx, orderID, map[string]string{"status": Failed, "reason": "DEAD_LETTERED"})
	if holdID == "" {
		return "no payment started, no hold: order FAILED"
	}
	_, _ = w.inv.Release(ctx, holdID, inventory.InPayment)
	return "no payment started: hold released, order FAILED"
}

// Process records the order in PostgreSQL first → mark the payment as started → call
// the PSP (idempotency key = order id) → CONFIRMED / FAILED / parked → Redis → read model.
func (w *Worker) Process(ctx context.Context, cmd CheckoutCmd) error {
	if err := cmd.Validate(); err != nil {
		return err
	}
	ids := map[string]string{"order_id": cmd.OrderID, "hold_id": cmd.HoldID}
	if cmd.Method == "" {
		cmd.Method = "card"
	}
	start := time.Now()
	inserted, err := w.repo.Insert(ctx, cmd, telemetry.TraceOf(ctx))
	w.journey.Rec(ctx, "order insert", "postgres", "orders", "insert → PENDING", ids,
		telemetry.Result(err, map[bool]string{true: "inserted", false: "exists (replay)"}[inserted]), start)
	if err != nil {
		return err
	}
	st, _, err := w.repo.Get(ctx, cmd.OrderID)
	if err != nil {
		return err
	}
	if st.Status != Pending {
		return w.settle(ctx, cmd.OrderID, cmd.HoldID, cmd.UserID, st.Status, "")
	}
	// Already parked by an earlier delivery: refresh the read model, never start again.
	if CustomerAction[cmd.Method] && st.PayState == PayActionRequired {
		return w.park(ctx, cmd)
	}
	// Outcome unknown after an earlier delivery: the sweeper asks the PSP; never charge again here.
	if st.PayState == PayUnknown {
		return nil
	}
	status, reason, pspRef := Failed, "", ""
	exists, err := w.inv.HoldExists(ctx, cmd.HoldID)
	switch {
	case err != nil:
		return err
	case !exists:
		reason = "HOLD_MISSING" // e.g. the sale was reset
	default:
		if !w.waitWhilePaused(ctx, cmd.OrderID) {
			return ctx.Err()
		}
		if err := w.repo.MarkPaymentStarted(ctx, cmd.OrderID); err != nil {
			return err
		}
		if CustomerAction[cmd.Method] {
			// Bank OTP / UPI: "start payment", then park. Nothing waits for the customer.
			if err = w.psp.Start(ctx, cmd.OrderID); err == nil {
				return w.park(ctx, cmd)
			}
			reason = err.Error() // no payment was started
		} else {
			pspRef, err = w.psp.Charge(ctx, cmd.OrderID)
			if errors.Is(err, payments.ErrUnknown) {
				// A timeout is an unknown outcome: money may have moved. Ask the PSP by idempotency key.
				res, serr := w.psp.Status(ctx, cmd.OrderID)
				if serr != nil {
					return w.markUnknown(ctx, cmd)
				}
				err, pspRef = statusErr(res), map[bool]string{true: "psp_" + cmd.OrderID}[res == payments.Paid]
			}
			if err == nil {
				status = Confirmed
			} else {
				reason = err.Error()
			}
		}
	}
	start = time.Now()
	err = w.repo.Finish(ctx, cmd.OrderID, status, reason, pspRef)
	w.journey.Rec(ctx, "order update", "postgres", "orders", "update PENDING → "+status, ids, telemetry.Result(err, status+" "+reason), start)
	if err != nil {
		return err
	}
	ordersTotal.WithLabelValues(map[string]string{Confirmed: "confirmed", Failed: "failed"}[status]).Inc()
	return w.settle(ctx, cmd.OrderID, cmd.HoldID, cmd.UserID, status, reason)
}

// statusErr maps a status-query answer to the charge result it stands for.
func statusErr(res string) error {
	switch res {
	case payments.Paid:
		return nil
	case payments.Declined:
		return payments.ErrDeclined
	}
	return payments.ErrPSPUnavailable // no payment: safe to release
}

// markUnknown keeps the hold and records payment state UNKNOWN with a deadline; the
// sweeper keeps asking the PSP until then, and flags the order NEEDS_REVIEW after it.
func (w *Worker) markUnknown(ctx context.Context, cmd CheckoutCmd) error {
	ids := map[string]string{"order_id": cmd.OrderID, "hold_id": cmd.HoldID}
	start := time.Now()
	deadline, err := w.repo.MarkUnknown(ctx, cmd.OrderID, w.cfg.ActionDeadline)
	w.journey.Rec(ctx, "payment UNKNOWN", "postgres", "orders", "update payment_state STARTED → UNKNOWN", ids, telemetry.Result(err, "hold kept"), start)
	if err != nil {
		return err
	}
	unknownPayments.Inc()
	_ = w.view.Put(ctx, cmd.OrderID, map[string]string{"status": Pending, "payment": PayUnknown, "user_id": cmd.UserID,
		"action_deadline": deadline.UTC().Format(time.RFC3339)})
	return nil
}

// park records ACTION_REQUIRED with a deadline and the bank-page link, then returns.
func (w *Worker) park(ctx context.Context, cmd CheckoutCmd) error {
	ids := map[string]string{"order_id": cmd.OrderID, "hold_id": cmd.HoldID}
	start := time.Now()
	deadline, err := w.repo.Park(ctx, cmd.OrderID, w.cfg.ActionDeadline)
	w.journey.Rec(ctx, "ACTION_REQUIRED", "postgres", "orders", "update payment_state STARTED → ACTION_REQUIRED", ids, telemetry.Result(err, "parked"), start)
	if err != nil {
		return err
	}
	next := "/bank/" + cmd.OrderID + "?method=" + cmd.Method + "&qty=" + strconv.Itoa(cmd.Qty) +
		"&deadline=" + strconv.FormatInt(deadline.UnixMilli(), 10)
	if t := telemetry.TraceOf(ctx); t != "" {
		next += "&traceparent=" + url.QueryEscape(t) // the bank page's result joins this trace
	}
	start = time.Now()
	err = w.view.Put(ctx, cmd.OrderID, map[string]string{"status": Pending, "payment": PayActionRequired, "method": cmd.Method,
		"user_id": cmd.UserID, "next_action": next, "action_deadline": deadline.UTC().Format(time.RFC3339)})
	w.journey.Rec(ctx, "read-model write", "dynamodb", StatusTable, "put PENDING / ACTION_REQUIRED", ids, telemetry.Result(err, "ok"), start)
	return nil
}

// settle brings Redis and the read model in line with PostgreSQL. Idempotent.
func (w *Worker) settle(ctx context.Context, orderID, holdID, userID, status, reason string) error {
	ids := map[string]string{"order_id": orderID, "hold_id": holdID}
	start := time.Now()
	var err error
	if status == Confirmed {
		_, err = w.inv.Confirm(ctx, holdID)
		w.journey.Rec(ctx, "units sold", "redis", "hold:"+holdID+", inv:*:held, inv:*:sold", "confirm script", ids, telemetry.Result(err, "held → sold"), start)
	} else {
		_, err = w.inv.Release(ctx, holdID, inventory.InPayment)
		w.journey.Rec(ctx, "units released", "redis", "hold:"+holdID+", inv:*:stock, "+inventory.ExpiryKey, "release script", ids, telemetry.Result(err, "held → stock"), start)
	}
	telemetry.Observe("redis", "settle_hold", start, err)
	if err != nil {
		return err
	}
	start = time.Now()
	err = w.view.Put(ctx, orderID, map[string]string{"status": status, "user_id": userID, "reason": reason})
	w.journey.Rec(ctx, "read-model write", "dynamodb", StatusTable, "put "+status, ids, telemetry.Result(err, "ok"), start)
	return nil
}

// ApplyPayment closes a parked order from a PSP result (or the deadline sweeper).
// Only a PENDING order moves, so a replayed or late event changes nothing.
func (w *Worker) ApplyPayment(ctx context.Context, ev payments.Event) error {
	status, reason, err := Outcome(ev.Result)
	if err != nil {
		return err
	}
	ids := map[string]string{"order_id": ev.OrderID}
	start := time.Now()
	if err := w.repo.ApplyResult(ctx, ev.Result, ev.OrderID, status, reason, ev.PSPRef); err != nil {
		return err
	}
	st, found, err := w.repo.Get(ctx, ev.OrderID)
	if err != nil {
		return err
	}
	if !found {
		// The result can overtake its checkout command (two topics, no order between them):
		// retry (bounded) while it is fresh. An old event for an unknown order (sale reset) is dropped.
		if at, perr := time.Parse(time.RFC3339Nano, ev.At); perr == nil && time.Since(at) < 2*time.Minute {
			w.journey.Rec(ctx, "order not written yet", "postgres", "orders", "select", ids, "retry", start)
			return errors.New("order row not written yet")
		}
		return nil
	}
	w.journey.Rec(ctx, "order update", "postgres", "orders", "update PENDING → "+st.Status, ids, st.Status+" ("+ev.Result+")", start)
	if st.Status == Pending {
		return nil
	}
	if st.Status == status {
		ordersTotal.WithLabelValues(map[string]string{Confirmed: "confirmed", Failed: "failed"}[status]).Inc()
	}
	return w.settle(ctx, ev.OrderID, st.HoldID, st.UserID, st.Status, st.Reason)
}
