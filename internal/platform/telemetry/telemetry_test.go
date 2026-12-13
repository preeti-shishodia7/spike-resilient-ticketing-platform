package telemetry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// install sets a provider with the production sampler and keep processor, exporting
// into a recorder.
func install(t *testing.T, ratio float64) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(Sampler(ratio)), sdktrace.WithSpanProcessor(NewKeepProcessor(rec, 100*time.Millisecond)))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return rec
}

func names(spans []sdktrace.ReadOnlySpan) []string {
	out := []string{}
	for _, s := range spans {
		out = append(out, s.Name())
	}
	return out
}

const sampledParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
const unsampledParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00"

func TestSamplingAndKeep(t *testing.T) {
	tests := []struct {
		name   string
		parent string
		ratio  float64
		slow   bool
		fail   bool
		kept   int
	}{
		{"sampled parent (an emulator journey)", sampledParent, 0, false, false, 2},
		{"unsampled parent, fast and fine: dropped", unsampledParent, 1, false, false, 0},
		{"unsampled parent, a step failed: kept", unsampledParent, 0, false, true, 2},
		{"new trace, ratio 1", "", 1, false, false, 2},
		{"new trace, ratio 0, fine: dropped", "", 0, false, false, 0},
		{"new trace, ratio 0, slow: kept", "", 0, true, false, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := install(t, tt.ratio)
			ctx := WithTrace(context.Background(), tt.parent)
			ctx, root := Span(ctx, "root")
			res := "ok"
			if tt.fail {
				res = Result(errors.New("boom"), "")
			}
			NewJourney("svc").Rec(ctx, "step", "redis", "k", "GET", map[string]string{"hold_id": "h1"}, res, time.Time{})
			if tt.slow {
				root.End(trace.WithTimestamp(time.Now().Add(time.Second)))
			} else {
				root.End()
			}
			if got := rec.Ended(); len(got) != tt.kept {
				t.Fatalf("kept %v", names(got))
			}
		})
	}
}

func TestPropagation(t *testing.T) {
	install(t, 1)
	ctx, span := Span(context.Background(), "producer")
	defer span.End()
	tp := TraceOf(ctx)
	if !strings.HasPrefix(tp, "00-"+TraceID(ctx)) || TraceOf(context.Background()) != "" || TraceID(context.Background()) != "" {
		t.Fatalf("traceparent %q", tp)
	}
	if got := TraceID(WithTrace(context.Background(), tp)); got != TraceID(ctx) {
		t.Fatal("WithTrace")
	}
	if WithTrace(ctx, "") != ctx {
		t.Fatal("empty traceparent changes nothing")
	}
	h := KafkaHeaders(ctx)
	if len(h) == 0 || h[0].Key != "traceparent" {
		t.Fatalf("headers %v", h)
	}
	carrier := headerCarrier(h)
	if carrier.Get("nope") != "" || len(carrier.Keys()) != len(h) {
		t.Fatal("carrier")
	}
	cctx, cs := Consume(context.Background(), &kgo.Record{Topic: "t", Headers: h, Key: []byte("k")}, "g")
	Fail(cctx, errors.New("x"))
	cs.End()
	if TraceID(cctx) != TraceID(ctx) {
		t.Fatal("consumer span not in the producer's trace")
	}
	hh := http.Header{}
	InjectHTTP(ctx, hh)
	if hh.Get("traceparent") != tp {
		t.Fatal("InjectHTTP")
	}
}

func TestMiddleware(t *testing.T) {
	rec := install(t, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/x/{id}", func(w http.ResponseWriter, r *http.Request) {
		NewJourney("svc").RecAs(r.Context(), "mock-psp", "psp call", "http", "PSP", "charge", nil, "ok", time.Time{})
		NewJourney("svc").Rec(r.Context(), "publish", "kafka", "topic", "produce", nil, "ok", time.Time{})
		NewJourney("svc").Rec(r.Context(), "insert", "postgres", "orders", "insert", nil, "ok", time.Time{})
		w.WriteHeader(500)
		w.(http.Flusher).Flush()
	})
	h := Middleware(mux)
	for _, path := range []string{"/v1/x/1", "/metrics"} {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("traceparent", sampledParent)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	got := rec.Ended()
	if len(got) != 4 {
		t.Fatalf("spans %v", names(got))
	}
	server := got[3]
	attrs := map[attribute.Key]attribute.Value{}
	for _, a := range server.Attributes() {
		attrs[a.Key] = a.Value
	}
	if server.Name() != "GET /v1/x/{id}" || attrs["http.response.status_code"].AsInt64() != 500 || server.Status().Description == "" ||
		server.SpanContext().TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Fatalf("server span %s %v %v", server.Name(), attrs, server.Status())
	}
	for _, s := range got[:3] {
		for _, a := range s.Attributes() {
			if strings.Contains(a.Value.Emit(), "postgres") && a.Key == "db.system.name" && a.Value.AsString() != "postgresql" {
				t.Fatal("semantic db name")
			}
		}
	}
	// No span in the context: nothing recorded.
	NewJourney("svc").Rec(context.Background(), "orphan", "redis", "k", "GET", nil, "ok", time.Time{})
	if len(rec.Ended()) != 4 {
		t.Fatal("orphan step recorded")
	}
}

func TestLoggingAddsTraceIDs(t *testing.T) {
	install(t, 1)
	var buf bytes.Buffer
	l := slog.New(traceHandler{slog.NewJSONHandler(&buf, nil)}).With("svc", "x").WithGroup("g")
	ctx, span := Span(context.Background(), "s")
	defer span.End()
	l.InfoContext(ctx, "hello")
	if !strings.Contains(buf.String(), TraceID(ctx)) || !strings.Contains(buf.String(), "span_id") {
		t.Fatal(buf.String())
	}
	SetupLogging()
}

func TestInitAndSetup(t *testing.T) {
	got := make(chan struct{}, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			got <- struct{}{}
		}
	}))
	defer srv.Close()
	prev := otel.GetTracerProvider()
	defer otel.SetTracerProvider(prev)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
	t.Setenv("TRACE_SAMPLE_RATIO", "1")
	stop := Setup(context.Background(), "test")
	_, span := Span(context.Background(), "exported")
	span.End()
	stop()
	<-got
	off, err := Init(context.Background(), TraceConfig{Service: "x"})
	if err != nil || off(context.Background()) != nil {
		t.Fatal("tracing off")
	}
	if Sampler(0).Description() == "" {
		t.Fatal("description")
	}
	k := NewKeepProcessor(sdktrace.NewSimpleSpanProcessor(tracetest.NewInMemoryExporter()), time.Second)
	if k.ForceFlush(context.Background()) != nil || k.Shutdown(context.Background()) != nil {
		t.Fatal("processor")
	}
	Observe("redis", "get", time.Now(), nil)
	if len(LatencyBuckets()) == 0 {
		t.Fatal("no buckets")
	}
}
