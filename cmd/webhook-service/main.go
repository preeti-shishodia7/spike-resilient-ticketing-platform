// webhook-service receives PSP webhooks: verify the signature, publish to
// payment.events, answer. No database (docs/02 §2.6).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/orders"
	"ticketing/internal/payments"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, "webhook-service")

	journey := telemetry.NewJourney("webhook-service")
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
	kc, err := kafka.NewClient(ctx, config.String("KAFKA_BROKERS", "kafka:9092"), orders.Topics(config.Int32("KAFKA_PARTITIONS", 6)),
		kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
	pool := httpx.NewPool("webhook", config.Int("POOL_WEBHOOK", 256))
	hook := payments.NewWebhook(config.String("PSP_WEBHOOK_SECRET", ""), orders.PaymentTopic, kc, journey)
	mux.HandleFunc("POST /v1/webhooks/psp/{provider}", pool.Wrap(hook.ServeHTTP))
	ready.Store(true)
	<-served // not ready, delay, drain (httpx.Serve)
	kc.Close()
	httpx.Step(signalled(), "kafka producer closed")
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}
