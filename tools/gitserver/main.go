// gitserver is the in-cluster Git repo Argo CD watches. Development only.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"ticketing/internal/platform/config"
	"ticketing/internal/platform/httpx"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	git, err := gitServer(ctx, config.String("GIT_ROOT", "/srv/git"))
	if err != nil {
		slog.Error("startup", "err", err)
		os.Exit(1)
	}
	mux := httpx.NewMux()
	httpx.Ready(mux, func() bool { return true }) // 503 once shutdown starts (httpx.Serve)
	mux.Handle("/", git)
	if err := httpx.Serve(ctx, ":"+config.String("PORT", "8080"), mux, httpx.DrainFromEnv()); err != nil {
		slog.Error("server", "err", err)
		os.Exit(1)
	}
}
