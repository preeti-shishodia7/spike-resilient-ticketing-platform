// Package admin holds the operator routes of the reference implementation: the
// reconciliation view, sale reset, PSP chaos settings, and the dead-letter tools.
package admin

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/inventory"
	"ticketing/internal/orders"
	"ticketing/internal/payments"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/telemetry"
)

// Admin serves the operator routes.
type Admin struct {
	inv          *inventory.Store
	repo         *orders.Repo
	rdb          *redis.Client
	kc           *kgo.Client
	brokers      string
	queueSeqKey  string
	admitRate    float64
	initialStock int
	onReset      func()
	journey      *telemetry.Journey
}

// Config holds what the operator routes need besides their clients.
type Config struct {
	Brokers      string
	QueueSeqKey  string
	AdmitRate    float64
	InitialStock int
	OnReset      func() // e.g. drop caches
}

// New returns the operator routes.
func New(inv *inventory.Store, repo *orders.Repo, rdb *redis.Client, kc *kgo.Client, cfg Config, journey *telemetry.Journey) *Admin {
	return &Admin{inv: inv, repo: repo, rdb: rdb, kc: kc, brokers: cfg.Brokers, queueSeqKey: cfg.QueueSeqKey,
		admitRate: cfg.AdmitRate, initialStock: cfg.InitialStock, onReset: cfg.OnReset, journey: journey}
}

// Stats compares the Redis gate with the PostgreSQL record — the reconciliation view
// from docs/04: oversell, stuck holds, every unit accounted for.
func (a *Admin) Stats(w http.ResponseWriter, r *http.Request) {
	c, err := a.inv.Counts(r.Context())
	if err != nil {
		httpx.Error(w, 503, err.Error())
		return
	}
	byStatus, confirmedUnits, err := a.repo.Summary(r.Context())
	if err != nil {
		byStatus = map[string]int{}
	}
	waiting, _ := a.inv.HoldsWaiting(r.Context())
	queued, _ := a.rdb.Get(r.Context(), a.queueSeqKey).Int64()
	httpx.WriteJSON(w, 200, map[string]any{
		"inventory":          map[string]int{"total": c.Total, "available": c.Available, "held": c.Held, "sold": c.Sold},
		"orders":             byStatus,
		"confirmed_units":    confirmedUnits,
		"holds_waiting":      waiting,
		"queue_joined":       queued,
		"invariant_ok":       c.Balanced(),
		"oversold_units":     max(0, confirmedUnits-c.Total),
		"pg_matches_redis":   confirmedUnits == c.Sold,
		"hold_ttl_sec":       a.inv.HoldTTL().Seconds(),
		"admit_rate_per_sec": a.admitRate,
	})
}

// Reset empties the sale: orders, Redis, and loads stock units again.
func (a *Admin) Reset(w http.ResponseWriter, r *http.Request) {
	stock, _ := strconv.Atoi(r.URL.Query().Get("stock"))
	if stock <= 0 {
		stock = a.initialStock
	}
	if err := a.repo.Truncate(r.Context()); err != nil {
		httpx.Error(w, 500, err.Error())
		return
	}
	if err := a.inv.Reset(r.Context(), stock); err != nil {
		httpx.Error(w, 500, err.Error())
		return
	}
	if err := payments.ClearLedger(r.Context(), a.rdb); err != nil {
		httpx.Error(w, 500, err.Error())
		return
	}
	if a.onReset != nil {
		a.onReset()
	}
	slog.InfoContext(r.Context(), "sale reset", "stock", stock)
	httpx.WriteJSON(w, 200, map[string]int{"stock": stock})
}

// PauseRedis makes Redis stop answering every client for the given seconds (CLIENT
// PAUSE): an outage with no data loss, since the local Redis has no persistence.
func (a *Admin) PauseRedis(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Seconds int `json:"seconds"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || req.Seconds < 1 || req.Seconds > 120 {
		httpx.Error(w, 400, "seconds 1..120")
		return
	}
	if err := a.rdb.ClientPause(r.Context(), time.Duration(req.Seconds)*time.Second).Err(); err != nil {
		httpx.Error(w, 503, err.Error())
		return
	}
	httpx.WriteJSON(w, 200, map[string]any{"paused_sec": req.Seconds})
}

// Chaos makes the mock PSP slow or flaky, to watch retries, the breaker and failed
// orders releasing their units.
func (a *Admin) Chaos(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TimeoutBefore float64 `json:"timeout_before_charge_rate"`
		TimeoutAfter  float64 `json:"timeout_after_charge_rate"`
		LatencyMs     int     `json:"latency_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TimeoutBefore < 0 || req.TimeoutAfter < 0 ||
		req.TimeoutBefore+req.TimeoutAfter > 1 || req.LatencyMs < 1 || req.LatencyMs > 10000 {
		httpx.Error(w, 400, "rates in 0..1 (sum at most 1), latency_ms in 1..10000")
		return
	}
	a.rdb.HSet(r.Context(), payments.ChaosKey, "timeout_before_charge_rate", req.TimeoutBefore,
		"timeout_after_charge_rate", req.TimeoutAfter, "latency_ms", req.LatencyMs)
	httpx.WriteJSON(w, 200, map[string]any{"applied": req, "note": "workers re-read these settings every 2 s"})
}

// Poison publishes one deliberately invalid message to a source topic, so it travels
// the real worker path: consume → permanent error → dead-letter topic.
func (a *Admin) Poison(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic string `json:"topic"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	oid := "o-poison-" + httpx.NewID()[:8]
	var val []byte
	switch req.Topic {
	case orders.CheckoutTopic: // no hold, quantity 0: can never become an order
		val, _ = json.Marshal(map[string]any{"order_id": oid, "hold_id": "", "qty": 0})
	case orders.PaymentTopic: // a result the order state machine does not know
		val, _ = json.Marshal(map[string]any{"order_id": oid, "result": "BOGUS", "at": time.Now().UTC().Format(time.RFC3339Nano)})
	default:
		httpx.Error(w, 400, "topic: "+orders.CheckoutTopic+" or "+orders.PaymentTopic)
		return
	}
	start := time.Now()
	pr, err := a.kc.ProduceSync(r.Context(), &kgo.Record{Topic: req.Topic, Key: []byte(oid), Value: val, Headers: telemetry.KafkaHeaders(r.Context())}).First()
	a.journey.Rec(r.Context(), "poison published", "kafka", kafka.Where(pr, req.Topic), "produce key="+oid, map[string]string{"order_id": oid}, telemetry.Result(err, "ok"), start)
	if err != nil {
		httpx.Error(w, 503, err.Error())
		return
	}
	httpx.WriteJSON(w, 202, map[string]any{"topic": pr.Topic, "partition": pr.Partition, "offset": pr.Offset, "key": oid, "value": string(val)})
}

// Parked is one message on a dead-letter topic.
type Parked struct {
	Time       string `json:"time"`
	Topic      string `json:"topic"`
	Partition  int32  `json:"partition"`
	Offset     int64  `json:"offset"`
	Key        string `json:"key"`
	Error      string `json:"error"`
	Source     string `json:"source_topic"`
	SourcePart string `json:"source_partition"`
	SourceOff  string `json:"source_offset"`
	Attempts   string `json:"attempts"`
	TraceID    string `json:"trace_id,omitempty"`
	rec        *kgo.Record
}

// readDLQ reads every record on the topics, from the start to the current end.
func (a *Admin) readDLQ(ctx context.Context, topics ...string) ([]Parked, error) {
	ends, err := kadm.NewClient(a.kc).ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	want := map[string]map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			if want[o.Topic] == nil {
				want[o.Topic] = map[int32]int64{}
			}
			want[o.Topic][o.Partition] = o.Offset
		}
	})
	if len(want) == 0 {
		return nil, nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(a.brokers), kgo.ConsumeTopics(topics...), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var out []Parked
	for len(want) > 0 && ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(rec *kgo.Record) {
			out = append(out, Parked{Time: rec.Timestamp.UTC().Format(time.RFC3339), Topic: rec.Topic, Partition: rec.Partition,
				Offset: rec.Offset, Key: string(rec.Key), Error: kafka.Header(rec, "error"), Source: kafka.Header(rec, "source_topic"),
				SourcePart: kafka.Header(rec, "source_partition"), SourceOff: kafka.Header(rec, "source_offset"),
				Attempts: kafka.Header(rec, "attempts"), TraceID: kafka.Header(rec, "traceparent"), rec: rec})
			if p := want[rec.Topic]; p != nil && rec.Offset+1 >= p[rec.Partition] {
				delete(p, rec.Partition)
				if len(p) == 0 {
					delete(want, rec.Topic)
				}
			}
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].rec.Timestamp.After(out[j].rec.Timestamp) })
	return out, nil
}

// ListDLQ lists parked messages on both dead-letter topics, newest first.
func (a *Admin) ListDLQ(w http.ResponseWriter, r *http.Request) {
	rows, err := a.readDLQ(r.Context(), orders.CheckoutDLQ, orders.PaymentDLQ)
	if err != nil {
		httpx.Error(w, 503, err.Error())
		return
	}
	list := make([]Parked, 0, min(len(rows), 200)) // [] not null when empty
	list = append(list, rows[:min(len(rows), 200)]...)
	httpx.WriteJSON(w, 200, map[string]any{"messages": list, "total": len(rows)})
}

// Redrive republishes one parked message (or every message on that dead-letter topic)
// to its source topic. Handlers are idempotent, so a re-drive is safe; a still-broken
// message is parked again.
func (a *Admin) Redrive(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic     string `json:"topic"`
		Partition *int32 `json:"partition"`
		Offset    *int64 `json:"offset"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Topic != orders.CheckoutDLQ && req.Topic != orders.PaymentDLQ {
		httpx.Error(w, 400, "topic: "+orders.CheckoutDLQ+" or "+orders.PaymentDLQ)
		return
	}
	rows, err := a.readDLQ(r.Context(), req.Topic)
	if err != nil {
		httpx.Error(w, 503, err.Error())
		return
	}
	n := 0
	for _, p := range rows {
		if (req.Partition != nil && *req.Partition != p.Partition) || (req.Offset != nil && *req.Offset != p.Offset) || p.Source == "" {
			continue
		}
		ctx := r.Context()
		if p.TraceID != "" {
			ctx = telemetry.WithTrace(ctx, p.TraceID) // the redriven message rejoins its original trace
		}
		start := time.Now()
		pr, err := a.kc.ProduceSync(ctx, &kgo.Record{Topic: p.Source, Key: p.rec.Key, Value: p.rec.Value,
			Headers: append(telemetry.KafkaHeaders(ctx), kgo.RecordHeader{Key: "redriven_from", Value: []byte(kafka.Where(p.rec, ""))})}).First()
		a.journey.Rec(ctx, "re-drive", "kafka", kafka.Where(pr, p.Source), "produce key="+p.Key,
			map[string]string{"from": kafka.Where(p.rec, "")}, telemetry.Result(err, "republished"), start)
		if err != nil {
			httpx.WriteJSON(w, 503, map[string]any{"error": err.Error(), "redriven": n})
			return
		}
		n++
	}
	httpx.WriteJSON(w, 200, map[string]int{"redriven": n})
}
