package orders

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"ticketing/internal/inventory"
	"ticketing/internal/payments"
)

var findings = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "reconciliation_findings", Help: "Continuous reconciliation (docs/04 §4.5): each check's count; 0 is healthy."}, []string{"check"})

// The reconciliation checks.
const (
	CheckOversold        = "oversold_units"
	CheckPaidNoOrder     = "payments_without_order"
	CheckChargedTwice    = "orders_charged_twice"
	CheckHoldsPastExpiry = "holds_past_expiry"
	CheckStuckOrders     = "orders_stuck_past_deadline"
)

// PaidNoOrderAfter is how long a successful payment may wait for its confirmation before it
// counts as "paid, no order" (docs/04, reconciliation table: 2 min).
const PaidNoOrderAfter = 2 * time.Minute

// Reconciler compares the PSP's ledger, the order record and the inventory gate.
type Reconciler struct {
	inv  *inventory.Store
	repo *Repo
	rdb  *redis.Client
	now  func() time.Time
}

// NewReconciler returns the reconciler.
func NewReconciler(inv *inventory.Store, repo *Repo, rdb *redis.Client) *Reconciler {
	for _, c := range []string{CheckOversold, CheckPaidNoOrder, CheckChargedTwice, CheckHoldsPastExpiry, CheckStuckOrders} {
		findings.WithLabelValues(c).Set(0)
	}
	return &Reconciler{inv: inv, repo: repo, rdb: rdb, now: time.Now}
}

// Run checks once and sets the gauges. A check that cannot run keeps its last value.
func (r *Reconciler) Run(ctx context.Context) map[string]int {
	out := map[string]int{}
	set := func(check string, n int, err error) {
		if err != nil {
			slog.WarnContext(ctx, "reconciliation check failed", "check", check, "err", err)
			return
		}
		out[check] = n
		findings.WithLabelValues(check).Set(float64(n))
	}
	// Oversold: more units confirmed (PostgreSQL) or sold (Redis) than the sale has.
	c, err := r.inv.Counts(ctx)
	if err == nil {
		_, units, serr := r.repo.Summary(ctx)
		err = serr
		set(CheckOversold, max(0, units-c.Total, c.Sold-c.Total), err)
	} else {
		set(CheckOversold, 0, err)
	}
	paidNoOrder, twice, err := r.ledger(ctx)
	set(CheckPaidNoOrder, paidNoOrder, err)
	set(CheckChargedTwice, twice, err)
	n, err := r.inv.OverdueHolds(ctx, r.now(), 30*time.Second)
	set(CheckHoldsPastExpiry, int(n), err)
	stuck, err := r.repo.Stuck(ctx)
	set(CheckStuckOrders, stuck, err)
	return out
}

// ledger walks the PSP's record: payments older than PaidNoOrderAfter with no confirmed
// order, and keys charged more than once.
func (r *Reconciler) ledger(ctx context.Context) (int, int, error) {
	var paid []string
	twice := 0
	cutoff := r.now().Add(-PaidNoOrderAfter).UnixMilli()
	iter := r.rdb.Scan(ctx, 0, payments.LedgerPrefix+"*", 1000).Iterator()
	for key := range iter.Vals(ctx) {
		m, err := r.rdb.HGetAll(ctx, key).Result()
		if err != nil {
			return 0, 0, err
		}
		if n, _ := strconv.Atoi(m["charges"]); n > 1 {
			twice++
		}
		if at, _ := strconv.ParseInt(m["at"], 10, 64); m["result"] == payments.Paid && at < cutoff {
			paid = append(paid, strings.TrimPrefix(key, payments.LedgerPrefix))
		}
	}
	if err := iter.Err(); err != nil {
		return 0, 0, err
	}
	missing := 0
	for i := 0; i < len(paid); i += 1000 {
		batch := paid[i:min(i+1000, len(paid))]
		ok, err := r.repo.Confirmed(ctx, batch)
		if err != nil {
			return 0, 0, err
		}
		missing += len(batch) - len(ok)
	}
	return missing, twice, nil
}

// ClearFindings drops this pod's findings when it loses the reconcile lease, so only
// the current holder reports.
func ClearFindings() { findings.Reset() }
