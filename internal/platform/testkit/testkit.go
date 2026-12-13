// Package testkit starts in-process or local stand-ins for the services' dependencies
// in tests: Redis (miniredis, Lua included), Kafka (kfake), PostgreSQL (embedded) and an
// in-memory DynamoDB. Tests need no Docker and no network after the first run.
package testkit

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/alicebob/miniredis/v2"
	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kfake"
)

// Redis returns a client on a fresh miniredis server, closed when the test ends.
func Redis(t testing.TB) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

// Kafka returns the seed address of a fresh in-memory Kafka cluster.
func Kafka(t testing.TB) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()[0]
}

var pgURL string

// PostgresURL is the URL of the database started by RunWithPostgres.
func PostgresURL() string { return pgURL }

// RunWithPostgres starts an embedded PostgreSQL for the package's tests, runs them and
// stops it. Use it from TestMain: os.Exit(testkit.RunWithPostgres(m)).
func RunWithPostgres(m *testing.M) int {
	port, err := freePort()
	if err != nil {
		fmt.Fprintln(os.Stderr, "free port:", err)
		return 1
	}
	dir, err := os.MkdirTemp("", "pgtest")
	if err != nil {
		fmt.Fprintln(os.Stderr, "temp dir:", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(dir) }()
	cache, _ := os.UserCacheDir()
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().Port(port).
		RuntimePath(filepath.Join(dir, "rt")).DataPath(filepath.Join(dir, "data")).
		BinariesPath(filepath.Join(cache, "ticketing-embedded-postgres", "bin")).CachePath(filepath.Join(cache, "ticketing-embedded-postgres")).
		Logger(nil))
	if err := pg.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "embedded postgres:", err)
		return 1
	}
	defer func() { _ = pg.Stop() }()
	pgURL = fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port)
	return m.Run()
}

func freePort() (uint32, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	p := l.Addr().(*net.TCPAddr).AddrPort().Port() // uint16: always fits
	return uint32(p), nil
}
