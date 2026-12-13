package payments

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/kafka"
	"ticketing/internal/platform/telemetry"
)

// Producer is the part of the Kafka client the webhook needs.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Webhook verifies PSP webhooks and publishes them to the payment-result topic.
// No database: the payment-result workers apply the result.
type Webhook struct {
	secret  string
	topic   string
	prod    Producer
	journey *telemetry.Journey
}

// NewWebhook returns the webhook handler.
func NewWebhook(secret, topic string, prod Producer, journey *telemetry.Journey) *Webhook {
	return &Webhook{secret: secret, topic: topic, prod: prod, journey: journey}
}

// ServeHTTP verifies the signature over the raw body, then publishes (key = order id)
// and answers 200. A replayed webhook is harmless: the worker only moves a PENDING order.
func (h *Webhook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("provider") != "mock" { // one path per provider; only the mock PSP here
		httpx.Error(w, 404, "UNKNOWN_PROVIDER")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	route := r.Method + " " + r.URL.Path
	if err != nil || !Verify(h.secret, body, r.Header.Get(SignatureHeader)) {
		h.journey.Rec(r.Context(), "webhook received", "http", route, "verify HMAC", nil, "rejected: bad signature", time.Time{})
		httpx.Error(w, 401, "INVALID_SIGNATURE")
		return
	}
	var ev Event
	if json.Unmarshal(body, &ev) != nil || ev.OrderID == "" || (ev.Result != "AUTHORISED" && ev.Result != "DECLINED") {
		httpx.Error(w, 400, "INVALID_EVENT")
		return
	}
	ids := map[string]string{"order_id": ev.OrderID, "payment_event": ev.PSPRef}
	h.journey.Rec(r.Context(), "webhook received and verified", "http", route, "verify HMAC", ids, "valid: "+ev.Result, time.Time{})
	start := time.Now()
	pr, err := h.prod.ProduceSync(r.Context(), &kgo.Record{Topic: h.topic, Key: []byte(ev.OrderID), Value: body,
		Headers: telemetry.KafkaHeaders(r.Context())}).First()
	telemetry.Observe("kafka", "produce_payment", start, err)
	h.journey.Rec(r.Context(), h.topic+" publish", "kafka", kafka.Where(pr, h.topic), "produce key="+ev.OrderID, ids, telemetry.Result(err, "ok"), start)
	if err != nil {
		httpx.Error(w, 503, "RETRY") // the PSP retries
		return
	}
	httpx.WriteJSON(w, 200, map[string]string{"status": "received"})
}
