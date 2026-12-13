// Package postgres connects to PostgreSQL and applies the schema.
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"ticketing/internal/platform/retry"
)

// Connect returns a pool with at most maxConns connections, once every statement in
// schema has run (statements must be idempotent).
func Connect(ctx context.Context, url string, maxConns int32, schema ...string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	var pool *pgxpool.Pool
	err = retry.Until(ctx, "postgres", func() error {
		if pool == nil {
			if pool, err = pgxpool.NewWithConfig(ctx, cfg); err != nil {
				return err
			}
		}
		for _, q := range schema {
			if _, err := pool.Exec(ctx, q); err != nil {
				return err
			}
		}
		return nil
	})
	return pool, err
}
