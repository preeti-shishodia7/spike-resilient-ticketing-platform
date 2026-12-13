package orders

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ticketing/internal/platform/telemetry"
)

// Schema is the order record. Every statement is idempotent, so an existing table is
// upgraded in place.
var Schema = []string{
	`CREATE TABLE IF NOT EXISTS orders (
  order_id   text PRIMARY KEY,
  hold_id    text NOT NULL UNIQUE,
  user_id    text NOT NULL,
  item_id    text NOT NULL,
  qty        int  NOT NULL CHECK (qty > 0),
  status     text NOT NULL,
  reason     text,
  psp_ref    text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
)`,
	`ALTER TABLE orders ADD COLUMN IF NOT EXISTS method text NOT NULL DEFAULT 'card'`,
	`ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_state text`,
	`ALTER TABLE orders ADD COLUMN IF NOT EXISTS action_deadline timestamptz`,
	`ALTER TABLE orders ADD COLUMN IF NOT EXISTS trace_id text`,
	// One small index for the sweeper queries (UnknownPayments, DueActions, Stuck): it holds
	// only PENDING orders, so it stays small however many orders are closed.
	`CREATE INDEX IF NOT EXISTS orders_pending_sweep ON orders (payment_state, action_deadline) WHERE status = 'PENDING'`,
	`DROP INDEX IF EXISTS orders_action_due`, // replaced by orders_pending_sweep
}

// The sweeper queries. All three read only PENDING orders.
const (
	sqlUnknownPayments = `SELECT order_id, hold_id, user_id, coalesce(trace_id,''), action_deadline < now() FROM orders
		WHERE status='PENDING' AND payment_state='UNKNOWN' AND reason IS DISTINCT FROM 'NEEDS_REVIEW' LIMIT $1`
	sqlDueActions = `SELECT order_id, coalesce(trace_id,'') FROM orders WHERE status='PENDING'
		AND payment_state='ACTION_REQUIRED' AND action_deadline < now() AND reason IS DISTINCT FROM 'NEEDS_REVIEW' LIMIT $1`
	sqlStuck = `SELECT count(*) FROM orders WHERE status='PENDING' AND (
		(action_deadline IS NOT NULL AND action_deadline < now() - interval '1 minute') OR
		(payment_state IS NULL AND created_at < now() - interval '5 minutes'))`
)

// Repo is the order record in PostgreSQL.
type Repo struct{ pg *pgxpool.Pool }

// NewRepo returns the repository.
func NewRepo(pg *pgxpool.Pool) *Repo { return &Repo{pg: pg} }

// State is the order's status and payment state.
type State struct {
	Status   string
	PayState string
	Reason   string
	HoldID   string
	UserID   string
}

// Insert records a PENDING order; it reports false if the order already existed.
func (r *Repo) Insert(ctx context.Context, c CheckoutCmd, trace string) (bool, error) {
	start := time.Now()
	tag, err := r.pg.Exec(ctx, `INSERT INTO orders (order_id, hold_id, user_id, item_id, qty, status, method, trace_id)
		VALUES ($1,$2,$3,$4,$5,'PENDING',$6,nullif($7,'')) ON CONFLICT (order_id) DO NOTHING`,
		c.OrderID, c.HoldID, c.UserID, c.ItemID, c.Qty, c.Method, trace)
	telemetry.Observe("postgres", "insert_order", start, err)
	return err == nil && tag.RowsAffected() == 1, err
}

// Get returns the order's state; found is false if there is no such order.
func (r *Repo) Get(ctx context.Context, orderID string) (State, bool, error) {
	var s State
	var pay, why *string
	err := r.pg.QueryRow(ctx, `SELECT status, payment_state, reason, hold_id, user_id FROM orders WHERE order_id=$1`, orderID).
		Scan(&s.Status, &pay, &why, &s.HoldID, &s.UserID)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, false, nil
	}
	if pay != nil {
		s.PayState = *pay
	}
	if why != nil {
		s.Reason = *why
	}
	return s, err == nil, err
}

// MarkPaymentStarted is written before the PSP call, so a dead letter can tell that a
// payment may have started.
func (r *Repo) MarkPaymentStarted(ctx context.Context, orderID string) error {
	_, err := r.pg.Exec(ctx, `UPDATE orders SET payment_state='STARTED', updated_at=now()
		WHERE order_id=$1 AND status='PENDING' AND payment_state IS NULL`, orderID)
	return err
}

// Finish moves a PENDING order to status. Only a PENDING order moves.
func (r *Repo) Finish(ctx context.Context, orderID, status, reason, pspRef string) error {
	start := time.Now()
	_, err := r.pg.Exec(ctx, `UPDATE orders SET status=$2, reason=nullif($3,''), psp_ref=nullif($4,''), updated_at=now()
		WHERE order_id=$1 AND status='PENDING'`, orderID, status, reason, pspRef)
	telemetry.Observe("postgres", "update_order", start, err)
	return err
}

// Park records ACTION_REQUIRED with a deadline (kept if already set) and returns it.
func (r *Repo) Park(ctx context.Context, orderID string, after time.Duration) (time.Time, error) {
	var deadline time.Time
	err := r.pg.QueryRow(ctx, `UPDATE orders SET payment_state='ACTION_REQUIRED',
		action_deadline = coalesce(action_deadline, now() + make_interval(secs => $2)), updated_at=now()
		WHERE order_id=$1 RETURNING action_deadline`, orderID, after.Seconds()).Scan(&deadline)
	return deadline, err
}

// MarkUnknown records payment state UNKNOWN with a deadline (kept if already set).
func (r *Repo) MarkUnknown(ctx context.Context, orderID string, after time.Duration) (time.Time, error) {
	var deadline time.Time
	err := r.pg.QueryRow(ctx, `UPDATE orders SET payment_state='UNKNOWN',
		action_deadline = coalesce(action_deadline, now() + make_interval(secs => $2)), updated_at=now()
		WHERE order_id=$1 AND status='PENDING' RETURNING action_deadline`, orderID, after.Seconds()).Scan(&deadline)
	return deadline, err
}

// Unknown is a payment whose outcome is not known yet.
type Unknown struct {
	OrderID, HoldID, UserID, Trace string
	Overdue                        bool
}

// UnknownPayments lists PENDING orders with payment state UNKNOWN (not flagged for review).
func (r *Repo) UnknownPayments(ctx context.Context, limit int) ([]Unknown, error) {
	rows, err := r.pg.Query(ctx, sqlUnknownPayments, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Unknown, error) {
		var u Unknown
		return u, row.Scan(&u.OrderID, &u.HoldID, &u.UserID, &u.Trace, &u.Overdue)
	})
}

// ApplyResult closes a PENDING order from a payment result.
func (r *Repo) ApplyResult(ctx context.Context, ev string, orderID, status, reason, pspRef string) error {
	start := time.Now()
	_, err := r.pg.Exec(ctx, `UPDATE orders SET status=$2, payment_state=$3, reason=nullif($4,''),
		psp_ref=nullif($5,''), updated_at=now() WHERE order_id=$1 AND status='PENDING'`,
		orderID, status, ev, reason, pspRef)
	telemetry.Observe("postgres", "apply_payment", start, err)
	return err
}

// MarkNeedsReview flags a PENDING order for a person; false if no PENDING order exists.
func (r *Repo) MarkNeedsReview(ctx context.Context, orderID string) (bool, error) {
	tag, err := r.pg.Exec(ctx, `UPDATE orders SET reason='NEEDS_REVIEW', updated_at=now() WHERE order_id=$1 AND status='PENDING'`, orderID)
	return err == nil && tag.RowsAffected() > 0, err
}

// Due is a parked order past its deadline.
type Due struct{ OrderID, Trace string }

// DueActions lists parked payments past their deadline (not flagged for review).
func (r *Repo) DueActions(ctx context.Context, limit int) ([]Due, error) {
	rows, err := r.pg.Query(ctx, sqlDueActions, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Due, error) {
		var d Due
		return d, row.Scan(&d.OrderID, &d.Trace)
	})
}

// Stuck counts PENDING orders past their payment deadline by more than a minute
// (flagged for review or not), and orders that never started a payment within 5 minutes.
func (r *Repo) Stuck(ctx context.Context) (int, error) {
	var n int
	err := r.pg.QueryRow(ctx, sqlStuck).Scan(&n)
	return n, err
}

// Confirmed returns which of ids are CONFIRMED orders.
func (r *Repo) Confirmed(ctx context.Context, ids []string) (map[string]bool, error) {
	rows, err := r.pg.Query(ctx, `SELECT order_id FROM orders WHERE order_id = ANY($1) AND status='CONFIRMED'`, ids)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	ids2, err := pgx.CollectRows(rows, pgx.RowTo[string])
	for _, id := range ids2 {
		out[id] = true
	}
	return out, err
}

// Summary counts orders by status and the units of confirmed orders.
func (r *Repo) Summary(ctx context.Context) (map[string]int, int, error) {
	rows, err := r.pg.Query(ctx, `SELECT status, count(*), coalesce(sum(qty),0) FROM orders GROUP BY status`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out, units := map[string]int{}, 0
	for rows.Next() {
		var s string
		var n, q int
		if err := rows.Scan(&s, &n, &q); err != nil {
			return nil, 0, err
		}
		out[s] = n
		if s == Confirmed {
			units = q
		}
	}
	return out, units, rows.Err()
}

// Truncate deletes every order (sale reset).
func (r *Repo) Truncate(ctx context.Context) error {
	_, err := r.pg.Exec(ctx, `TRUNCATE orders`)
	return err
}
