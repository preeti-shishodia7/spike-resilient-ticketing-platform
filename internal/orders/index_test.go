package orders

import (
	"context"
	"strings"
	"testing"
)

// TestSweeperQueriesUseIndex checks that the three sweeper queries read the partial index
// on PENDING orders, not the whole table, on 100,000 orders of which 1% are PENDING.
func TestSweeperQueriesUseIndex(t *testing.T) {
	e := setup(t, "checkout")
	ctx := context.Background()
	t.Cleanup(func() { _, _ = e.pg.Exec(ctx, `TRUNCATE orders`) })
	// 99,000 closed orders; 1,000 PENDING: 400 not started, 300 STARTED, 200 ACTION_REQUIRED
	// (half past the deadline), 100 UNKNOWN.
	seed := `INSERT INTO orders (order_id, hold_id, user_id, item_id, qty, status, payment_state, action_deadline, created_at)
	SELECT 'o-'||i, 'h-'||i, 'u-'||(i % 5000), 'item', 1,
	  CASE WHEN i <= 99000 THEN (CASE WHEN i % 20 = 0 THEN 'FAILED' ELSE 'CONFIRMED' END) ELSE 'PENDING' END,
	  CASE WHEN i <= 99000 THEN (CASE WHEN i % 3 = 0 THEN 'ACTION_REQUIRED' ELSE 'AUTHORISED' END)
	       WHEN i <= 99400 THEN NULL WHEN i <= 99700 THEN 'STARTED'
	       WHEN i <= 99900 THEN 'ACTION_REQUIRED' ELSE 'UNKNOWN' END,
	  CASE WHEN i % 3 = 0 OR i > 99700 THEN now() + ((i % 2) * 2 - 1) * interval '10 minutes' END,
	  now() - (i % 600) * interval '1 second'
	FROM generate_series(1, 100000) i`
	for _, q := range []string{seed, `ANALYZE orders`} {
		if _, err := e.pg.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for name, q := range map[string]string{
		"UnknownPayments": sqlUnknownPayments, "DueActions": sqlDueActions, "Stuck": sqlStuck,
	} {
		var args []any
		if strings.Contains(q, "$1") {
			args = append(args, 100)
		}
		rows, err := e.pg.Query(ctx, "EXPLAIN "+q, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, line)
		}
		rows.Close()
		text := strings.Join(plan, "\n")
		t.Logf("%s:\n%s", name, text)
		if strings.Contains(text, "Seq Scan") || !strings.Contains(text, "orders_pending_sweep") {
			t.Errorf("%s does not use orders_pending_sweep", name)
		}
	}
}
