// emulator is the local UI, mock PSP and operator helpers. Development only.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"ticketing/internal/emulator"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, "emulator")
	journey := telemetry.NewJourney("emulator")
	e := emulator.New(emulator.Config{
		APIURL:        config.String("API_URL", "http://purchase-service:8080"),
		AuthURL:       config.String("AUTH_URL", "http://auth-service:8080"),
		AdminToken:    config.String("ADMIN_TOKEN", ""),
		TurnstileKey:  config.String("TURNSTILE_SECRET", ""),
		WebhookURL:    config.String("WEBHOOK_URL", "http://webhook-service:8080/v1/webhooks/psp/mock"),
		LoadgenURL:    config.String("LOADGEN_URL", "http://loadgen:8080"),
		PromURL:       config.String("PROM_URL", "http://kps-prometheus.monitoring:9090"),
		TempoURL:      config.String("TEMPO_URL", "http://tempo:3200"),
		WebhookSecret: config.String("PSP_WEBHOOK_SECRET", ""),
		HPAName:       config.String("HPA_NAME", "purchase-service"),
		Namespace:     config.String("NAMESPACE", "ticketing"),
		BaselinePods:  config.Int("BASELINE_PODS", 2),
		MaxPrewarm:    config.Int("MAX_PREWARM", 6), // HPA max is 8: pre-warm leaves ≥ 2 pods of headroom (docs/02 §2.8)
	}, emulator.NewInClusterKube(), journey)
	mux := httpx.NewMux()
	httpx.Ready(mux, func() bool { return true }) // 503 once shutdown starts (httpx.Serve)
	if err := e.Register(mux); err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
	slog.Info("emulator ready", "port", config.String("PORT", "8080"))
	if err := httpx.Serve(ctx, ":"+config.String("PORT", "8080"), mux, httpx.DrainFromEnv()); err != nil {
		slog.Error("server", "err", err)
		os.Exit(1)
	}
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}
