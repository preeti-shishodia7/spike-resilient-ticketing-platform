// loadgen is the in-cluster load generator, driven by the emulator or `make loadtest`.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ticketing/internal/loadgen"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, "loadgen")
	mux := httpx.NewMux()
	httpx.Ready(mux, func() bool { return true }) // 503 once shutdown starts (httpx.Serve)
	// Tokens for load-test users come from the auth service's demo-only route.
	tokens := loadgen.HTTPTokenSource(&http.Client{Timeout: 60 * time.Second}, config.String("AUTH_URL", "http://auth-service:8080"),
		config.String("ADMIN_TOKEN", ""))
	// A running load test stops after the server has drained, not at the signal.
	bg, stopBG := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBG()
	loadgen.Register(bg, mux, config.String("TARGET_URL", "http://purchase-service:8080"), config.String("ITEM_ID", "sneaker-drop"), tokens)
	if err := httpx.Serve(ctx, ":"+config.String("PORT", "8080"), mux, httpx.DrainFromEnv()); err != nil {
		slog.Error("server", "err", err)
		os.Exit(1)
	}
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}
