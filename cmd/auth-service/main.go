// auth-service serves sign-up, sign-in and token refresh (docs/08) on its own pods,
// pool and store, apart from the purchase path.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"ticketing/internal/auth"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	signalled := httpx.SignalClock(ctx)
	flush := telemetry.Setup(ctx, "auth-service")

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

	pem, err := os.ReadFile(config.String("AUTH_SIGNING_KEY_FILE", "/etc/auth/private.pem"))
	exitOn(err)
	key, err := auth.ParsePrivateKey(pem)
	exitOn(err)
	db := dynamodb.Connect(ctx, config.String("DYNAMODB_ENDPOINT", "http://dynamodb:8000"), auth.UsersTable, auth.SessionsTable)
	svc := auth.NewService(auth.Config{
		Params: auth.Params{Time: config.Uint32("ARGON2_TIME", 1), MemoryKiB: config.Uint32("ARGON2_MEMORY_KIB", 65536),
			Threads: config.Uint8("ARGON2_THREADS", 1)},
		RefreshTTL:    config.Seconds("REFRESH_TOKEN_TTL_SEC", 30*24*time.Hour),
		HashSlots:     config.Int("AUTH_HASH_SLOTS", 4),
		FailuresMax:   config.Int("AUTH_FAILURES_MAX", 5),
		FailureWindow: config.Seconds("AUTH_FAILURE_WINDOW_SEC", 15*time.Minute),
		IPFailuresMax: config.Int("AUTH_IP_FAILURES_MAX", 50),
		TrustProxy:    config.String("TRUST_PROXY", "false") == "true",
		DemoRoutes:    config.String("DEMO_ROUTES", "false") == "true",
	}, db, auth.NewSigner(key, config.Seconds("ACCESS_TOKEN_TTL_SEC", 15*time.Minute)), &auth.Turnstile{
		URL:    config.String("TURNSTILE_VERIFY_URL", "http://emulator:8080/turnstile/v0/siteverify"),
		Secret: config.String("TURNSTILE_SECRET", ""),
		Client: &http.Client{Timeout: config.Seconds("TURNSTILE_TIMEOUT_SEC", 2*time.Second)},
	})

	// The auth route group's own concurrency limit, apart from the purchase pools.
	pool := httpx.NewPool("auth", config.Int("POOL_AUTH", 64))
	mux.HandleFunc("POST /v1/users", pool.Wrap(svc.Signup))
	mux.HandleFunc("POST /v1/sessions", pool.Wrap(svc.SignIn))
	mux.HandleFunc("POST /v1/sessions/refresh", pool.Wrap(svc.Refresh))
	mux.HandleFunc("POST /v1/admin/demo-tokens", auth.AdminOnly(config.String("ADMIN_TOKEN", ""), svc.DemoTokens))
	ready.Store(true)
	slog.Info("auth-service ready")
	<-served // not ready, delay, drain (httpx.Serve)
	flush()
	httpx.Step(signalled(), "traces flushed: exiting")
}

func exitOn(err error) {
	if err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
}
