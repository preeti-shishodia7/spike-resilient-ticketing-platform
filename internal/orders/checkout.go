package orders

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/inventory"
	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/telemetry"
)

var checkoutsPublished = promauto.NewCounter(prometheus.CounterOpts{
	Name: "checkouts_published_total", Help: "Checkout commands written to Kafka."})

// Producer is the part of the Kafka client that publishes.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// API serves checkout and order status in the purchase service.
type API struct {
	inv     *inventory.Store
	prod    Producer
	view    *ReadModel
	journey *telemetry.Journey
}

// NewAPI returns the order routes of the purchase service.
func NewAPI(inv *inventory.Store, prod Producer, view *ReadModel, journey *telemetry.Journey) *API {
	return &API{inv: inv, prod: prod, view: view, journey: journey}
}

// Checkout moves the hold HELD → IN_PAYMENT in Redis, then the command goes to Kafka and we answer
// 202 Accepted. The order id is derived from the hold, so retries never create a second order.
func (a *API) Checkout(w http.ResponseWriter, r *http.Request) {
	var req struct {
		HoldID string `json:"hold_id"`
		Method string `json:"payment_method"`
	}
	user := identity.User(r.Context()) // from the verified token, never from the body
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.HoldID == "" || user == "" {
		httpx.Error(w, 400, "hold_id required")
		return
	}
	if req.Method == "" {
		req.Method = "card"
	}
	if !ValidMethod(req.Method) {
		httpx.Error(w, 400, "payment_method: card, card_otp or upi")
		return
	}
	ctx := r.Context()
	orderID := OrderIDFor(req.HoldID)
	ids := map[string]string{"hold_id": req.HoldID, "order_id": orderID}
	start := time.Now()
	code, qty, err := a.inv.BeginCheckout(ctx, req.HoldID, user)
	a.journey.Rec(ctx, "checkout: hold HELD → IN_PAYMENT", "redis", inventory.HoldKey(req.HoldID)+", "+inventory.ExpiryKey, "checkout script (EVALSHA)", ids,
		telemetry.Result(err, map[inventory.CheckoutCode]string{inventory.HoldGone: "HOLD_EXPIRED", inventory.CheckoutOK: "IN_PAYMENT",
			inventory.AlreadyPaying: "already IN_PAYMENT", inventory.NotYourHold: "NOT_YOUR_HOLD"}[code]), start)
	if err != nil {
		httpx.Error(w, 503, "INVENTORY_UNAVAILABLE")
		return
	}
	switch code {
	case inventory.HoldGone:
		httpx.Error(w, 410, "HOLD_EXPIRED")
		return
	case inventory.NotYourHold:
		httpx.Error(w, 403, "NOT_YOUR_HOLD")
		return
	case inventory.AlreadyPaying:
		httpx.WriteJSON(w, 202, map[string]any{"order_id": orderID, "status": "ACCEPTED", "replayed": true})
		return
	}
	cmd, _ := json.Marshal(CheckoutCmd{OrderID: orderID, HoldID: req.HoldID, UserID: user, ItemID: a.inv.Item(), Qty: qty, Method: req.Method})
	start = time.Now()
	// Keyed by order id: all events of one order stay ordered on one partition.
	pr, err := a.prod.ProduceSync(ctx, &kgo.Record{Topic: CheckoutTopic, Key: []byte(orderID), Value: cmd, Headers: telemetry.KafkaHeaders(ctx)}).First()
	telemetry.Observe("kafka", "produce", start, err)
	a.journey.Rec(ctx, "checkout publish", "kafka", kafka.Where(pr, CheckoutTopic), "produce key="+orderID, ids, telemetry.Result(err, "ok"), start)
	if err != nil {
		_ = a.inv.UndoCheckout(context.WithoutCancel(ctx), req.HoldID)
		httpx.Error(w, 503, "ORDER_PIPELINE_UNAVAILABLE")
		return
	}
	checkoutsPublished.Inc()
	start = time.Now()
	err = a.view.Put(ctx, orderID, map[string]string{"status": "ACCEPTED", "user_id": user})
	if err == nil {
		err = a.view.AddToUser(ctx, user, orderID)
	}
	a.journey.Rec(ctx, "read-model write", "dynamodb", StatusTable, "put ACCEPTED", ids, telemetry.Result(err, "ok"), start)
	httpx.WriteJSON(w, 202, map[string]any{"order_id": orderID, "status": "ACCEPTED"})
}

// GetOrder answers from the read model; only the order's owner may read it (403).
func (a *API) GetOrder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("order_id")
	start := time.Now()
	m, err := a.view.Get(r.Context(), id)
	res := "not found"
	if m != nil {
		res = m["status"] + " " + m["payment"]
	}
	a.journey.Rec(r.Context(), "status poll", "dynamodb", StatusTable, "get", map[string]string{"order_id": id}, telemetry.Result(err, res), start)
	if err != nil {
		httpx.Error(w, 503, "STATUS_UNAVAILABLE")
		return
	}
	if m == nil {
		httpx.Error(w, 404, "UNKNOWN_ORDER")
		return
	}
	if m["user_id"] != identity.User(r.Context()) {
		httpx.Error(w, 403, "NOT_YOUR_ORDER")
		return
	}
	httpx.WriteJSON(w, 200, m)
}

// ListOrders serves GET /v1/orders: the signed-in user's orders, the way back from
// another device.
func (a *API) ListOrders(w http.ResponseWriter, r *http.Request) {
	user := identity.User(r.Context())
	ids, err := a.view.OfUser(r.Context(), user)
	if err != nil {
		httpx.Error(w, 503, "STATUS_UNAVAILABLE")
		return
	}
	out := []map[string]string{}
	for _, id := range ids {
		if m, err := a.view.Get(r.Context(), id); err == nil && m != nil && m["user_id"] == user {
			out = append(out, m)
		}
	}
	httpx.WriteJSON(w, 200, map[string]any{"orders": out})
}
