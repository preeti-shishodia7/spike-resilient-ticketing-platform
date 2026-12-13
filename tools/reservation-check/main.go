// reservation-check is a thin HTTP wrapper around internal/inventory, the same Redis
// gate the purchase service runs (docs/02 §2.4), so its load test exercises that code.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"ticketing/internal/inventory"
	"ticketing/internal/platform/config"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/redis"
)

func main() {
	ctx := context.Background()
	rdb := redis.Connect(ctx, config.String("REDIS_ADDR", "localhost:6379"), 256)
	inv := inventory.NewStore(rdb, "check", config.Seconds("HOLD_TTL_SEC", 30*time.Second), config.Int("USER_LIMIT", 2))
	go inv.RunReaper(ctx, 500*time.Millisecond)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events/{event_id}/holds", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			UserID string `json:"user_id"`
			Qty    int    `json:"qty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.UserID == "" || req.Qty < 1 {
			httpx.Error(w, 400, "user_id and qty>=1 required")
			return
		}
		idem := r.Header.Get("Idempotency-Key")
		if idem == "" {
			httpx.Error(w, 400, "Idempotency-Key header required")
			return
		}
		out, id, err := inv.Reserve(r.Context(), req.UserID, req.Qty, idem, httpx.NewID())
		switch {
		case err != nil:
			httpx.Error(w, 503, "inventory unavailable")
		case out == inventory.Reserved:
			httpx.WriteJSON(w, 201, map[string]any{"hold_id": id, "expires_in_sec": inv.HoldTTL().Seconds()})
		case out == inventory.Replayed:
			httpx.WriteJSON(w, 200, map[string]any{"hold_id": id, "replayed": true})
		case out == inventory.Limit:
			httpx.Error(w, 409, "LIMIT_REACHED")
		default:
			httpx.Error(w, 409, "SOLD_OUT")
		}
	})
	mux.HandleFunc("POST /confirm/{hold}", func(w http.ResponseWriter, r *http.Request) {
		n, err := inv.Confirm(r.Context(), r.PathValue("hold"))
		switch {
		case err != nil:
			httpx.Error(w, 503, "inventory unavailable")
		case n == 0:
			httpx.Error(w, 410, "HOLD_EXPIRED_OR_CONFIRMED")
		default:
			httpx.WriteJSON(w, 200, map[string]any{"confirmed_units": n})
		}
	})
	mux.HandleFunc("POST /release/{hold}", func(w http.ResponseWriter, r *http.Request) {
		n, _ := inv.Release(r.Context(), r.PathValue("hold"), "")
		httpx.WriteJSON(w, 200, map[string]any{"released_units": n})
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		c, err := inv.Counts(r.Context())
		if err != nil {
			httpx.Error(w, 503, err.Error())
			return
		}
		httpx.WriteJSON(w, 200, map[string]any{"total": c.Total, "available": c.Available, "held": c.Held, "sold": c.Sold,
			"invariant_ok": c.Balanced(), "oversold": max(0, c.Held+c.Sold-c.Total)})
	})
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, r *http.Request) {
		stock, _ := strconv.Atoi(r.URL.Query().Get("stock"))
		if stock <= 0 {
			stock = 1000
		}
		if err := inv.Reset(r.Context(), stock); err != nil {
			httpx.Error(w, 503, err.Error())
			return
		}
		httpx.WriteJSON(w, 200, map[string]int{"stock": stock})
	})
	addr := ":" + config.String("PORT", "8080")
	log.Printf("reservation check listening on %s (hold ttl %s)", addr, inv.HoldTTL())
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
