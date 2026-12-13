package postgres

import (
	"context"
	"os"
	"testing"

	"ticketing/internal/platform/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.RunWithPostgres(m)) }

func TestConnectAppliesSchema(t *testing.T) {
	ctx := context.Background()
	pool, err := Connect(ctx, testkit.PostgresURL(), 2, `CREATE TABLE IF NOT EXISTS t (id int)`, `INSERT INTO t VALUES (1)`)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM t`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("count %d, %v", n, err)
	}
	if pool.Config().MaxConns != 2 {
		t.Fatalf("max conns %d", pool.Config().MaxConns)
	}
}

func TestConnectErrors(t *testing.T) {
	if _, err := Connect(context.Background(), "::not a url::", 1); err == nil {
		t.Fatal("bad URL must fail")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Connect(ctx, testkit.PostgresURL(), 1, `NOT SQL`); err == nil {
		t.Fatal("bad schema with a cancelled context must fail")
	}
}
