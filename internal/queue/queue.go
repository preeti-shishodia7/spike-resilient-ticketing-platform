// Package queue is the waiting room: a position from a Redis counter, a token stored
// in DynamoDB, and stateless admission (position ≤ rate × seconds since the sale opened).
package queue

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/telemetry"
)

// Table holds waiting-room registrations.
const Table = "queue_tokens"

var joins = promauto.NewCounter(prometheus.CounterOpts{
	Name: "waiting_room_joins_total", Help: "Users who joined the waiting room."})

// Admission is a user's place in the waiting room.
type Admission struct {
	Token         string  `json:"token"`
	Position      int64   `json:"position"`
	Admitted      bool    `json:"admitted"`
	AdmittedSoFar int64   `json:"admitted_so_far"`
	EtaSec        float64 `json:"eta_sec"`
}

// Admit computes admission: rate users per second are admitted since openedMs.
func Admit(token string, pos, openedMs, nowMs int64, rate float64) Admission {
	if rate <= 0 {
		rate = 1
	}
	admitted := int64(rate * float64(nowMs-openedMs) / 1000)
	wait := math.Max(0, float64(pos-admitted)/rate)
	return Admission{Token: token, Position: pos, Admitted: pos <= admitted,
		AdmittedSoFar: admitted, EtaSec: math.Round(wait*10) / 10}
}

// Room is the waiting room of one item.
type Room struct {
	rdb       *redis.Client
	ddb       *dynamodb.Store
	item      string
	openedKey string
	rate      float64
	journey   *telemetry.Journey
}

// NewRoom returns the waiting room. openedKey holds the sale's opening time (ms).
func NewRoom(rdb *redis.Client, ddb *dynamodb.Store, item, openedKey string, rate float64, journey *telemetry.Journey) *Room {
	return &Room{rdb: rdb, ddb: ddb, item: item, openedKey: openedKey, rate: rate, journey: journey}
}

// Rate is the admission rate per second.
func (q *Room) Rate() float64 { return q.rate }

// SeqKey counts joins.
func (q *Room) SeqKey() string { return "queue:" + q.item + ":seq" }

func (q *Room) admission(ctx context.Context, token string, pos int64) Admission {
	opened, _ := q.rdb.Get(ctx, q.openedKey).Int64()
	return Admit(token, pos, opened, time.Now().UnixMilli(), q.rate)
}

// Join registers userID and returns its admission.
func (q *Room) Join(ctx context.Context, userID string) (Admission, error) {
	if a, ok, err := q.Status(ctx, userID); err != nil || ok { // one position per account
		return a, err
	}
	start := time.Now()
	pos, err := q.rdb.Incr(ctx, q.SeqKey()).Result()
	telemetry.Observe("redis", "queue_incr", start, err)
	q.journey.Rec(ctx, "queue join", "redis", q.SeqKey(), "INCR", nil, telemetry.Result(err, "position "+strconv.FormatInt(pos, 10)), start)
	if err != nil {
		return Admission{}, err
	}
	token := "q-" + httpx.NewID()
	start = time.Now()
	created, err := q.ddb.PutNew(ctx, Table, map[string]string{"pk": entryKey(userID), "token": token, "user_id": userID,
		"position": strconv.FormatInt(pos, 10), "expires_at": strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)})
	q.journey.Rec(ctx, "queue entry stored", "dynamodb", Table, "put if new", nil,
		telemetry.Result(err, map[bool]string{true: "new", false: "already queued"}[created]), start)
	if err != nil {
		return Admission{}, err
	}
	if !created { // one position per account: a second join returns the first
		a, _, err := q.Status(ctx, userID)
		return a, err
	}
	joins.Inc()
	return q.admission(ctx, token, pos), nil
}

func entryKey(user string) string { return "user#" + user }

// Status returns the user's admission; found is false if the user has not joined.
func (q *Room) Status(ctx context.Context, userID string) (Admission, bool, error) {
	start := time.Now()
	m, err := q.ddb.Get(ctx, Table, entryKey(userID))
	q.journey.Rec(ctx, "queue status poll", "dynamodb", Table, "get", nil,
		telemetry.Result(err, map[bool]string{true: "found", false: "not queued"}[m != nil]), start)
	if err != nil || m == nil {
		return Admission{}, false, err
	}
	pos, _ := strconv.ParseInt(m["position"], 10, 64)
	return q.admission(ctx, m["token"], pos), true, nil
}

// JoinHandler serves POST /v1/events/{event_id}/queue-entries for the signed-in user.
func (q *Room) JoinHandler(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("event_id") != q.item {
		httpx.Error(w, 404, "UNKNOWN_EVENT")
		return
	}
	user := identity.User(r.Context())
	if user == "" {
		httpx.Error(w, 401, "UNAUTHENTICATED")
		return
	}
	a, err := q.Join(r.Context(), user)
	if err != nil {
		httpx.Error(w, 503, "QUEUE_UNAVAILABLE")
		return
	}
	httpx.WriteJSON(w, 201, a)
}

// StatusHandler serves GET /v1/events/{event_id}/queue-entries/current: the signed-in
// user's place.
func (q *Room) StatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("event_id") != q.item {
		httpx.Error(w, 404, "UNKNOWN_EVENT")
		return
	}
	a, ok, err := q.Status(r.Context(), identity.User(r.Context()))
	if err != nil {
		httpx.Error(w, 503, "QUEUE_UNAVAILABLE")
		return
	}
	if !ok {
		httpx.Error(w, 404, "NOT_IN_QUEUE")
		return
	}
	httpx.WriteJSON(w, 200, a)
}
