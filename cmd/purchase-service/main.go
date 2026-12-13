// purchase-service serves reserve, checkout and order status (docs/02 §2.6): one
// deployment, three request pools (reserve, writes, status), each with its own limit.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/admin"
	"ticketing/internal/auth"
	"ticketing/internal/inventory"
	"ticketing/internal/orders"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/postgres"
	"ticketing/internal/platform/redis"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/queue"
	"ticketing/internal/switches"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, "purchase-service")
	// Background loops run until the server has drained, not until the signal.
	bg, stopBG := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBG()

	journey := telemetry.NewJourney("purchase-service")
	mux := httpx.NewMux()
	var ready atomic.Bool
	httpx.Ready(mux, ready.Load)
	served := make(chan struct{})
	go func() {
		if err := httpx.Serve(ctx, ":"+config.String("PORT", "8080"), telemetry.Middleware(httpx.Instrument(mux)), httpx.DrainFromEnv()); err != nil {
			slog.Error("server", "err", err)
			os.Exit(1)
		}
		close(served)
	}()

	brokers := config.String("KAFKA_BROKERS", "kafka:9092")
	rdb := redis.Connect(ctx, config.String("REDIS_ADDR", "redis:6379"), 200)
	ddb := dynamodb.Connect(ctx, config.String("DYNAMODB_ENDPOINT", "http://dynamodb:8000"), queue.Table, orders.StatusTable)
	kc, err := kafka.NewClient(ctx, brokers, orders.Topics(config.Int32("KAFKA_PARTITIONS", 6)), kgo.RequiredAcks(kgo.AllISRAcks()))
	exitOn(err)
	pg, err := postgres.Connect(ctx, config.String("POSTGRES_URL", "postgres://ticketing@postgres:5432/ticketing"), 2, orders.Schema...)
	exitOn(err)

	stock := config.Int("INITIAL_STOCK", 50000)
	inv := inventory.NewStore(rdb, config.String("ITEM_ID", "sneaker-drop"), config.Seconds("HOLD_TTL_SEC", time.Minute), config.Int("USER_LIMIT", 2))
	exitOn(inv.Load(ctx, stock)) // first pod loads the sale; later pods change nothing
	room := queue.NewRoom(rdb, ddb, inv.Item(), inv.OpenedKey(), config.Float("ADMIT_RATE", 200), journey)
	items := inventory.NewHandler(inv, journey)
	sw := switches.New(rdb)
	items.PauseWith(func(c context.Context) bool { return sw.On(c, switches.SalePause) })
	repo := orders.NewRepo(pg)
	api := orders.NewAPI(inv, kc, orders.NewReadModel(ddb), journey)
	ops := admin.New(inv, repo, rdb, kc, admin.Config{Brokers: brokers, QueueSeqKey: room.SeqKey(), AdmitRate: room.Rate(),
		InitialStock: stock, OnReset: items.ForgetCache}, journey)

	reserve := httpx.NewPool("reserve", config.Int("POOL_RESERVE", 256))
	write := httpx.NewPool("write", config.Int("POOL_WRITE", 256))
	status := httpx.NewPool("status", config.Int("POOL_STATUS", 256))

	// Access tokens are checked here, locally, with the auth service's public key: no
	// call to the auth service on any request. The user comes from the token.
	pub, err := os.ReadFile(config.String("AUTH_PUBLIC_KEY_FILE", "/etc/auth/public.pem"))
	exitOn(err)
	key, err := auth.ParsePublicKey(pub)
	exitOn(err)
	guard := auth.NewGuard(auth.NewVerifier(key), config.Seconds("AUTH_PURCHASE_GRACE_SEC", 45*time.Minute))
	adminToken := config.String("ADMIN_TOKEN", "")

	// Public, cacheable at the edge.
	mux.HandleFunc("GET /v1/events/{event_id}/availability", status.Wrap(items.GetItem))
	// Signed in: an unexpired token.
	mux.HandleFunc("POST /v1/events/{event_id}/queue-entries", status.Wrap(guard.Require(room.JoinHandler)))
	mux.HandleFunc("GET /v1/events/{event_id}/queue-entries/current", status.Wrap(guard.Require(room.StatusHandler)))
	mux.HandleFunc("POST /v1/events/{event_id}/holds", reserve.Wrap(guard.Require(items.Reserve)))
	// Signed in, with the purchase grace; ownership is checked by each handler (403).
	mux.HandleFunc("DELETE /v1/holds/{hold_id}", reserve.Wrap(guard.RequireWithGrace(items.CancelHold)))
	mux.HandleFunc("POST /v1/orders", write.Wrap(guard.RequireWithGrace(api.Checkout)))
	mux.HandleFunc("GET /v1/orders/{order_id}", status.Wrap(guard.RequireWithGrace(api.GetOrder)))
	mux.HandleFunc("GET /v1/orders", status.Wrap(guard.RequireWithGrace(api.ListOrders)))
	// Operator routes (reference implementation only): the admin token from a secret.
	mux.HandleFunc("GET /v1/admin/stats", auth.AdminOnly(adminToken, ops.Stats))
	mux.HandleFunc("POST /v1/admin/reset", auth.AdminOnly(adminToken, ops.Reset))
	mux.HandleFunc("POST /v1/admin/chaos", auth.AdminOnly(adminToken, ops.Chaos))
	mux.HandleFunc("POST /v1/admin/poison", auth.AdminOnly(adminToken, ops.Poison))
	mux.HandleFunc("GET /v1/admin/dlq", auth.AdminOnly(adminToken, ops.ListDLQ))
	mux.HandleFunc("POST /v1/admin/dlq/redrive", auth.AdminOnly(adminToken, ops.Redrive))
	mux.HandleFunc("GET /v1/admin/switches", auth.AdminOnly(adminToken, sw.Handler))
	mux.HandleFunc("POST /v1/admin/switches", auth.AdminOnly(adminToken, sw.Handler))
	mux.HandleFunc("POST /v1/admin/chaos/redis", auth.AdminOnly(adminToken, ops.PauseRedis))

	var loops sync.WaitGroup
	loops.Go(func() { inv.RunReaper(bg, 500*time.Millisecond) })
	loops.Go(func() { inv.RunGauges(bg, time.Second) })
	loops.Go(func() { sw.RunGauges(bg, time.Second) })
	ready.Store(true)
	slog.Info("purchase-service ready")
	<-served // not ready, delay, drain (httpx.Serve)
	stopBG()
	loops.Wait()
	httpx.Step(signalled(), "background loops stopped")
	kc.Close()
	pg.Close()
	_ = rdb.Close()
	httpx.Step(signalled(), "kafka, postgres and redis clients closed")
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}

func exitOn(err error) {
	if err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
}
