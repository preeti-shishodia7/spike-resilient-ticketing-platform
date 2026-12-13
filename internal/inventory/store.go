// Package inventory is the Redis inventory gate (docs/02 §2.4): atomic holds with a
// TTL, a per-user limit, idempotent retries, and a reaper that returns expired holds.
package inventory

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"ticketing/internal/platform/telemetry"
)

// Hold states.
const (
	Held      = "HELD"
	InPayment = "IN_PAYMENT"
)

// ExpiryKey is the sorted set hold_id → expiry (ms); only HELD holds are in it.
const ExpiryKey = "holds:expiry"

var (
	holdsExpired = promauto.NewCounter(prometheus.CounterOpts{
		Name: "holds_expired_total", Help: "Unpaid holds released by the reaper."})
	inventoryGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "inventory_units", Help: "Units by state (available, held, sold, total)."}, []string{"state"})
)

// Outcome of a reservation.
type Outcome int

// Reservation outcomes, as returned by the reserve script.
const (
	SoldOut  Outcome = 0
	Reserved Outcome = 1
	Replayed Outcome = 2
	Limit    Outcome = 3
)

// CheckoutCode is the result of moving a hold to IN_PAYMENT.
type CheckoutCode int

// Checkout outcomes, as returned by the checkout script.
const (
	HoldGone       CheckoutCode = 0
	CheckoutOK     CheckoutCode = 1
	AlreadyPaying  CheckoutCode = 2
	NotYourHold    CheckoutCode = 4
	checkoutFailed CheckoutCode = -1
)

// Counts are the unit counters of one item.
type Counts struct {
	Total     int `json:"total"`
	Available int `json:"available"`
	Held      int `json:"held"`
	Sold      int `json:"sold"`
}

// Balanced reports whether every unit is accounted for and none is oversold.
func (c Counts) Balanced() bool { return c.Available+c.Held+c.Sold == c.Total && c.Available >= 0 }

// Store is the inventory of one item in Redis.
type Store struct {
	rdb       *redis.Client
	item      string
	holdTTL   time.Duration
	userLimit int
}

// NewStore returns the store for item.
func NewStore(rdb *redis.Client, item string, holdTTL time.Duration, userLimit int) *Store {
	return &Store{rdb: rdb, item: item, holdTTL: holdTTL, userLimit: userLimit}
}

// Item is the item id.
func (s *Store) Item() string { return s.item }

// HoldTTL is how long an unpaid hold lives.
func (s *Store) HoldTTL() time.Duration { return s.holdTTL }

// Key returns the counter key of the item: total, stock, held or sold.
func (s *Store) Key(part string) string { return "inv:" + s.item + ":" + part }

// HoldKey is the Redis hash of one hold.
func HoldKey(holdID string) string { return "hold:" + holdID }

// UserKey is the per-user unit counter of the item.
func (s *Store) UserKey(userID string) string { return "user:" + s.item + ":" + userID }

// OpenedKey holds the time the sale opened (ms), used by the waiting room.
func (s *Store) OpenedKey() string { return "sale:" + s.item + ":opened_ms" }

// Load sets up the sale if it is not loaded yet; later pods change nothing.
func (s *Store) Load(ctx context.Context, stock int) error {
	return s.rdb.MSetNX(ctx, s.Key("total"), stock, s.Key("stock"), stock, s.Key("held"), 0,
		s.Key("sold"), 0, s.OpenedKey(), time.Now().UnixMilli()).Err()
}

// Reset empties the whole Redis database and loads the sale again with stock units.
func (s *Store) Reset(ctx context.Context, stock int) error {
	if err := s.rdb.FlushDB(ctx).Err(); err != nil {
		return err
	}
	return s.rdb.MSet(ctx, s.Key("total"), stock, s.Key("stock"), stock, s.Key("held"), 0,
		s.Key("sold"), 0, s.OpenedKey(), time.Now().UnixMilli()).Err()
}

// Reserve takes qty units for userID. The same (userID, idemKey) always returns the
// same hold for 10 minutes. holdID is used if a new hold is created.
func (s *Store) Reserve(ctx context.Context, userID string, qty int, idemKey, holdID string) (Outcome, string, error) {
	keys := []string{s.Key("stock"), s.Key("held"), s.UserKey(userID), "idem:" + userID + ":" + idemKey, HoldKey(holdID), ExpiryKey}
	start := time.Now()
	res, err := reserveLua.Run(ctx, s.rdb, keys, qty, s.userLimit, holdID, userID, s.item,
		s.holdTTL.Milliseconds(), time.Now().UnixMilli()).Slice()
	telemetry.Observe("redis", "reserve_lua", start, err)
	if err != nil {
		return SoldOut, "", err
	}
	if len(res) != 2 {
		return SoldOut, "", errors.New("reserve script: unexpected reply")
	}
	code, _ := res[0].(int64)
	id, _ := res[1].(string)
	return Outcome(code), id, nil
}

// BeginCheckout moves a hold from HELD to IN_PAYMENT and returns its quantity.
func (s *Store) BeginCheckout(ctx context.Context, holdID, userID string) (CheckoutCode, int, error) {
	start := time.Now()
	res, err := checkoutLua.Run(ctx, s.rdb, []string{HoldKey(holdID), ExpiryKey}, holdID, userID).Int64Slice()
	telemetry.Observe("redis", "checkout_lua", start, err)
	if err != nil {
		return checkoutFailed, 0, err
	}
	if len(res) != 2 {
		return checkoutFailed, 0, errors.New("checkout script: unexpected reply")
	}
	return CheckoutCode(res[0]), int(res[1]), nil
}

// UndoCheckout returns an IN_PAYMENT hold to HELD (the order could not be queued).
func (s *Store) UndoCheckout(ctx context.Context, holdID string) error {
	return uncheckoutLua.Run(ctx, s.rdb, []string{HoldKey(holdID), ExpiryKey}, holdID).Err()
}

// Confirm moves the hold's units to sold. It returns the units moved (0 if none).
func (s *Store) Confirm(ctx context.Context, holdID string) (int, error) {
	start := time.Now()
	n, err := confirmLua.Run(ctx, s.rdb, []string{HoldKey(holdID), ExpiryKey}, holdID).Int()
	telemetry.Observe("redis", "confirm_lua", start, err)
	return n, err
}

// Release returns the hold's units to stock if the hold is in state (any if "").
func (s *Store) Release(ctx context.Context, holdID, state string) (int, error) {
	start := time.Now()
	n, err := releaseLua.Run(ctx, s.rdb, []string{HoldKey(holdID), ExpiryKey}, holdID, state).Int()
	telemetry.Observe("redis", "release_lua", start, err)
	return n, err
}

// Hold returns the fields of a hold (empty map if it does not exist).
func (s *Store) Hold(ctx context.Context, holdID string) (map[string]string, error) {
	return s.rdb.HGetAll(ctx, HoldKey(holdID)).Result()
}

// HoldExists reports whether the hold still exists.
func (s *Store) HoldExists(ctx context.Context, holdID string) (bool, error) {
	n, err := s.rdb.Exists(ctx, HoldKey(holdID)).Result()
	return n > 0, err
}

// Counts reads the unit counters.
func (s *Store) Counts(ctx context.Context) (Counts, error) {
	start := time.Now()
	v, err := s.rdb.MGet(ctx, s.Key("total"), s.Key("stock"), s.Key("held"), s.Key("sold")).Result()
	telemetry.Observe("redis", "inventory_mget", start, err)
	if err != nil {
		return Counts{}, err
	}
	n := make([]int, 4)
	for i, x := range v {
		if str, ok := x.(string); ok {
			n[i], _ = strconv.Atoi(str)
		}
	}
	return Counts{Total: n[0], Available: n[1], Held: n[2], Sold: n[3]}, nil
}

// HoldsWaiting counts HELD holds (not yet in payment).
func (s *Store) HoldsWaiting(ctx context.Context) (int64, error) {
	return s.rdb.ZCard(ctx, ExpiryKey).Result()
}

// OverdueHolds counts HELD holds still waiting more than grace past their expiry: the
// reaper should have released them.
func (s *Store) OverdueHolds(ctx context.Context, now time.Time, grace time.Duration) (int64, error) {
	return s.rdb.ZCount(ctx, ExpiryKey, "-inf", strconv.FormatInt(now.Add(-grace).UnixMilli(), 10)).Result()
}

// ExpireDue releases up to limit HELD holds whose expiry is before now. Safe in every
// replica: the release script gives units back at most once per hold.
func (s *Store) ExpireDue(ctx context.Context, now time.Time, limit int64) (int, error) {
	ids, err := s.rdb.ZRangeArgs(ctx, redis.ZRangeArgs{Key: ExpiryKey, ByScore: true, Start: "-inf",
		Stop: strconv.FormatInt(now.UnixMilli(), 10), Count: limit}).Result()
	if err != nil {
		return 0, err
	}
	released := 0
	for _, id := range ids {
		if n, err := s.Release(ctx, id, Held); err == nil && n > 0 {
			holdsExpired.Inc()
			released++
		}
	}
	return released, nil
}

// RunReaper releases expired holds every period until ctx ends.
func (s *Store) RunReaper(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = s.ExpireDue(ctx, time.Now(), 500)
		}
	}
}

// RunGauges publishes the unit counters as metrics every period until ctx ends.
func (s *Store) RunGauges(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if c, err := s.Counts(ctx); err == nil {
			inventoryGauge.WithLabelValues("total").Set(float64(c.Total))
			inventoryGauge.WithLabelValues("available").Set(float64(c.Available))
			inventoryGauge.WithLabelValues("held").Set(float64(c.Held))
			inventoryGauge.WithLabelValues("sold").Set(float64(c.Sold))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
