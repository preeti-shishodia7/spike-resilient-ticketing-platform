// order-worker runs one worker group, chosen by -group: "checkout" (checkout.commands,
// calls the PSP) or "payment-result" (payment.events, one transaction per result).
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/inventory"
	"ticketing/internal/orders"
	"ticketing/internal/payments"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/postgres"
	"ticketing/internal/platform/redis"
	"ticketing/internal/platform/telemetry"
	"ticketing/internal/switches"
)

func main() {
	group := flag.String("group", config.String("WORKER_GROUP", "checkout"), "checkout | payment-result")
	flag.Parse()
	telemetry.SetupLogging()
	g, ok := orders.Groups[*group]
	if !ok {
		slog.Error("-group must be checkout or payment-result", "group", *group)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, g.Service)
	journey := telemetry.NewJourney(g.Service)
	mux := httpx.NewMux()
	var ready atomic.Bool
	httpx.Ready(mux, ready.Load)
	served := make(chan struct{})
	go func() {
		if err := httpx.Serve(ctx, ":"+config.String("PORT", "8080"), mux, httpx.DrainFromEnv()); err != nil {
			slog.Error("server", "err", err)
			os.Exit(1)
		}
		close(served)
	}()

	brokers := config.String("KAFKA_BROKERS", "kafka:9092")
	topics := orders.Topics(config.Int32("KAFKA_PARTITIONS", 6))
	rdb := redis.Connect(ctx, config.String("REDIS_ADDR", "redis:6379"), 200)
	ddb := dynamodb.Connect(ctx, config.String("DYNAMODB_ENDPOINT", "http://dynamodb:8000"), orders.StatusTable)
	pg, err := postgres.Connect(ctx, config.String("POSTGRES_URL", "postgres://ticketing@postgres:5432/ticketing"),
		config.Int32("WORKER_PG_POOL", 32), orders.Schema...) // this group's own pool limit
	exitOn(err)
	prod, err := kafka.NewClient(ctx, brokers, topics, kgo.RequiredAcks(kgo.AllISRAcks()))
	exitOn(err)

	sw := switches.New(rdb)
	inv := inventory.NewStore(rdb, config.String("ITEM_ID", "sneaker-drop"), config.Seconds("HOLD_TTL_SEC", time.Minute), config.Int("USER_LIMIT", 2))
	repo := orders.NewRepo(pg)
	w := orders.NewWorker(g, orders.WorkerConfig{
		RetryMax: config.Int("WORKER_RETRY_MAX", 5), RetryFor: config.Seconds("WORKER_RETRY_MAX_SEC", time.Minute),
		Concurrency: config.Int("WORKER_CONCURRENCY", 64), ActionDeadline: config.Seconds("ACTION_DEADLINE_SEC", 3*time.Minute),
		ShutdownGrace: config.Seconds("WORKER_SHUTDOWN_SEC", 25*time.Second),
	}, inv, repo, orders.NewReadModel(ddb), payments.NewMockPSP(rdb, journey), prod, journey)
	w.PauseWith(func(c context.Context) bool { return sw.On(c, switches.CheckoutPause) })

	// The sweeper and the lag reporter run in exactly one pod of all worker pods (Redis lease).
	go orders.Lease(ctx, rdb, "sweeper", 5*time.Second, w.Sweep, nil)
	rec := orders.NewReconciler(inv, repo, rdb)
	go orders.Lease(ctx, rdb, "reconcile", 15*time.Second, func(c context.Context) { rec.Run(c) }, orders.ClearFindings)
	go sw.RunGauges(ctx, time.Second)
	adm := kadm.NewClient(prod)
	go orders.Lease(ctx, rdb, "lag", 3*time.Second, func(c context.Context) { orders.ReportLag(c, adm) }, orders.ClearLag)

	// WORKER_CONSUMERS group members per pod. Keep replicas × WORKER_CONSUMERS =
	// partitions: fewer leaves partitions shared, more leaves consumers idle.
	n := config.Int("WORKER_CONSUMERS", 3)
	var wg sync.WaitGroup
	consumers := make([]*kgo.Client, 0, n)
	for range n {
		// A group with no committed offset starts 5 minutes back: nothing produced during a
		// first rollout is skipped, and hours of old load-test records are not replayed.
		cl, err := kafka.NewClient(ctx, brokers, topics, kgo.ConsumerGroup(g.Name), kgo.ConsumeTopics(g.Topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(time.Now().Add(-5*time.Minute).UnixMilli())),
			kgo.DisableAutoCommit(), kgo.FetchMaxWait(100*time.Millisecond))
		exitOn(err)
		consumers = append(consumers, cl)
		wg.Add(1)
		go func() { defer wg.Done(); w.Run(ctx, cl) }()
	}
	ready.Store(true)
	slog.Info("consumers started", "topic", g.Topic, "group", g.Name, "per_pod", n)
	wg.Wait() // each consumer: stop polling, finish or abandon in-flight records, commit (orders.Worker.Run)
	for _, cl := range consumers {
		cl.Close() // leaves the group: partitions move to the other members at once
	}
	httpx.Step(signalled(), "left the consumer group")
	prod.Close()
	pg.Close()
	_ = rdb.Close()
	httpx.Step(signalled(), "producer, postgres and redis closed")
	<-served
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}

func exitOn(err error) {
	if err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
}
