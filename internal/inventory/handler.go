package inventory

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"golang.org/x/sync/singleflight"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/telemetry"
)

var reservations = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "reservations_total", Help: "Reservation outcomes."}, []string{"result"})

// Handler serves the item read and the reservation routes.
type Handler struct {
	store   *Store
	journey *telemetry.Journey
	paused  func(context.Context) bool // the sale.pause kill switch
	sf      singleflight.Group
	cache   atomic.Pointer[cachedItem]
}

type cachedItem struct {
	at   time.Time
	body map[string]any
}

// NewHandler returns the inventory HTTP handlers.
func NewHandler(store *Store, journey *telemetry.Journey) *Handler {
	return &Handler{store: store, journey: journey, paused: func(context.Context) bool { return false }}
}

// PauseWith sets the sale.pause switch: while it is on, reserve answers 503 SALE_PAUSED.
func (h *Handler) PauseWith(paused func(context.Context) bool) { h.paused = paused }

// ForgetCache drops the cached item (after a reset).
func (h *Handler) ForgetCache() { h.cache.Store(nil) }

// GetItem is the hot read path (50:1 reads). Concurrent misses are coalesced into one
// Redis call (singleflight) and the result is cached for 250 ms.
func (h *Handler) GetItem(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("event_id") != h.store.Item() {
		httpx.Error(w, 404, "UNKNOWN_EVENT")
		return
	}
	if c := h.cache.Load(); c != nil && time.Since(c.at) < 250*time.Millisecond {
		httpx.WriteJSON(w, 200, c.body)
		return
	}
	v, err, _ := h.sf.Do("item", func() (any, error) {
		c, err := h.store.Counts(r.Context())
		if err != nil {
			return nil, err
		}
		body := map[string]any{"item_id": h.store.Item(), "name": "Limited sneaker drop", "price_inr": 9999,
			"available": c.Available, "sold_out": c.Available <= 0}
		h.cache.Store(&cachedItem{at: time.Now(), body: body})
		return body, nil
	})
	if err != nil {
		httpx.Error(w, 503, "INVENTORY_UNAVAILABLE")
		return
	}
	httpx.WriteJSON(w, 200, v)
}

// Reserve takes units for the user and answers with a hold.
func (h *Handler) Reserve(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("event_id") != h.store.Item() {
		httpx.Error(w, 404, "UNKNOWN_EVENT")
		return
	}
	if h.paused(r.Context()) {
		trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("ticketing.switch", "sale.pause"))
		reservations.WithLabelValues("paused").Inc()
		w.Header().Set("Retry-After", "30")
		httpx.Error(w, 503, "SALE_PAUSED")
		return
	}
	var req struct {
		Qty int `json:"qty"`
	}
	user := identity.User(r.Context()) // from the verified token, never from the body
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || user == "" || req.Qty < 1 || req.Qty > 10 {
		httpx.Error(w, 400, "qty 1..10 required")
		return
	}
	idem := r.Header.Get("Idempotency-Key")
	if idem == "" {
		idem = httpx.NewID()
	}
	holdID := "h-" + httpx.NewID()
	start := time.Now()
	out, id, err := h.store.Reserve(r.Context(), user, req.Qty, idem, holdID)
	result := map[Outcome]string{Reserved: "HELD", Replayed: "replayed", Limit: "LIMIT_REACHED", SoldOut: "SOLD_OUT"}[out]
	h.journey.Rec(r.Context(), "hold", "redis", h.store.Key("stock")+", hold:"+holdID+", "+ExpiryKey+", user:"+h.store.Item()+":<user>",
		"reserve script (EVALSHA)", map[string]string{"hold_id": holdID}, telemetry.Result(err, result), start)
	if err != nil {
		reservations.WithLabelValues("error").Inc()
		httpx.Error(w, 503, "INVENTORY_UNAVAILABLE")
		return
	}
	switch out {
	case Reserved:
		reservations.WithLabelValues("held").Inc()
		httpx.WriteJSON(w, 201, map[string]any{"hold_id": id, "qty": req.Qty, "expires_in_sec": h.store.HoldTTL().Seconds()})
	case Replayed:
		reservations.WithLabelValues("replayed").Inc()
		httpx.WriteJSON(w, 200, map[string]any{"hold_id": id, "replayed": true})
	case Limit:
		reservations.WithLabelValues("limit").Inc()
		httpx.Error(w, 409, "LIMIT_REACHED")
	default:
		reservations.WithLabelValues("sold_out").Inc()
		httpx.Error(w, 409, "SOLD_OUT")
	}
}

// CancelHold returns the units of a HELD hold to stock.
func (h *Handler) CancelHold(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("hold_id")
	hold, err := h.store.Hold(r.Context(), id)
	if err != nil {
		httpx.Error(w, 503, "INVENTORY_UNAVAILABLE")
		return
	}
	switch {
	case len(hold) == 0:
		httpx.Error(w, 404, "UNKNOWN_HOLD")
		return
	case hold["user"] != identity.User(r.Context()):
		httpx.Error(w, 403, "NOT_YOUR_HOLD")
		return
	}
	n, err := h.store.Release(r.Context(), id, Held)
	if err != nil {
		httpx.Error(w, 503, "INVENTORY_UNAVAILABLE")
		return
	}
	httpx.WriteJSON(w, 200, map[string]int{"released_units": n})
}
