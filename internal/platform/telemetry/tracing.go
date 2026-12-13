package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// TraceConfig sets up tracing (docs/04 §4.3). Sampling: a request that arrives with a
// sampled traceparent (every emulator journey) is always kept; otherwise a SampleRatio
// share of new traces is kept (1% under load), plus every request that ends in an error
// or takes longer than SlowAfter, decided per service when its request ends.
type TraceConfig struct {
	Service     string
	Endpoint    string // OTLP/HTTP, e.g. http://tempo:4318; "" turns tracing off
	SampleRatio float64
	SlowAfter   time.Duration
}

var propagator = propagation.TraceContext{}

// Init installs the tracer provider and the W3C trace-context propagator. The returned
// function flushes and stops it.
func Init(ctx context.Context, cfg TraceConfig) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagator)
	if cfg.Endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(strings.TrimRight(cfg.Endpoint, "/")+"/v1/traces"))
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname() // the pod name in Kubernetes
	res := resource.NewSchemaless(attribute.String("service.name", cfg.Service), attribute.String("service.instance.id", host))
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res),
		sdktrace.WithSampler(Sampler(cfg.SampleRatio)),
		sdktrace.WithSpanProcessor(NewKeepProcessor(sdktrace.NewBatchSpanProcessor(exp), cfg.SlowAfter)))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

func tracer() trace.Tracer { return otel.Tracer("ticketing") }

// Sampler keeps every trace whose parent is sampled and ratio of new traces; every other
// span is still recorded (RecordOnly), so the keep processor can keep it if it fails or
// is slow.
func Sampler(ratio float64) sdktrace.Sampler {
	return sampler{ratio: sdktrace.TraceIDRatioBased(ratio)}
}

type sampler struct{ ratio sdktrace.Sampler }

func (s sampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	psc := trace.SpanContextFromContext(p.ParentContext)
	r := sdktrace.SamplingResult{Decision: sdktrace.RecordOnly, Tracestate: psc.TraceState()}
	switch {
	case psc.IsValid() && psc.IsSampled():
		r.Decision = sdktrace.RecordAndSample
	case !psc.IsValid():
		if s.ratio.ShouldSample(p).Decision == sdktrace.RecordAndSample {
			r.Decision = sdktrace.RecordAndSample
		}
	}
	return r
}

func (s sampler) Description() string { return "ticketing: parent, ratio, then keep errors and slow" }

// KeepProcessor passes sampled spans on. Spans of unsampled traces wait until their
// local root ends; if any of them failed or the root took longer than slow, all of them
// are passed on, else dropped. Tail sampling within one service.
type KeepProcessor struct {
	next sdktrace.SpanProcessor
	slow time.Duration
	mu   sync.Mutex
	wait map[trace.TraceID][]sdktrace.ReadOnlySpan
}

// NewKeepProcessor wraps next (a batch processor).
func NewKeepProcessor(next sdktrace.SpanProcessor, slow time.Duration) *KeepProcessor {
	return &KeepProcessor{next: next, slow: slow, wait: map[trace.TraceID][]sdktrace.ReadOnlySpan{}}
}

// OnStart implements sdktrace.SpanProcessor.
func (k *KeepProcessor) OnStart(ctx context.Context, s sdktrace.ReadWriteSpan) {
	k.next.OnStart(ctx, s)
}

// OnEnd implements sdktrace.SpanProcessor.
func (k *KeepProcessor) OnEnd(s sdktrace.ReadOnlySpan) {
	if s.SpanContext().IsSampled() {
		k.next.OnEnd(s)
		return
	}
	id := s.SpanContext().TraceID()
	localRoot := !s.Parent().IsValid() || s.Parent().IsRemote()
	k.mu.Lock()
	spans := append(k.wait[id], s)
	if !localRoot {
		if len(k.wait) < 20000 { // bounded: under extreme load some keeps are lost, never memory
			k.wait[id] = spans
		}
		k.mu.Unlock()
		return
	}
	delete(k.wait, id)
	k.mu.Unlock()
	keep := s.EndTime().Sub(s.StartTime()) > k.slow
	for _, sp := range spans {
		keep = keep || sp.Status().Code == codes.Error
	}
	if !keep {
		return
	}
	for _, sp := range spans {
		k.next.OnEnd(kept{sp})
	}
}

// Shutdown implements sdktrace.SpanProcessor.
func (k *KeepProcessor) Shutdown(ctx context.Context) error { return k.next.Shutdown(ctx) }

// ForceFlush implements sdktrace.SpanProcessor.
func (k *KeepProcessor) ForceFlush(ctx context.Context) error { return k.next.ForceFlush(ctx) }

// kept marks a span of a kept trace as sampled, so the batch processor exports it.
type kept struct{ sdktrace.ReadOnlySpan }

func (k kept) SpanContext() trace.SpanContext {
	sc := k.ReadOnlySpan.SpanContext()
	return sc.WithTraceFlags(sc.TraceFlags().WithSampled(true))
}

// headerCarrier adapts Kafka record headers to the propagator.
type headerCarrier []kgo.RecordHeader

func (h *headerCarrier) Get(key string) string {
	for _, x := range *h {
		if x.Key == key {
			return string(x.Value)
		}
	}
	return ""
}

func (h *headerCarrier) Set(key, value string) {
	*h = append(*h, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h *headerCarrier) Keys() []string {
	out := make([]string, 0, len(*h))
	for _, x := range *h {
		out = append(out, x.Key)
	}
	return out
}

// KafkaHeaders returns record headers carrying ctx's trace context (W3C traceparent).
func KafkaHeaders(ctx context.Context) []kgo.RecordHeader {
	var h headerCarrier
	propagator.Inject(ctx, &h)
	return h
}

// FromKafka returns ctx carrying the trace context of the record's headers.
func FromKafka(ctx context.Context, headers []kgo.RecordHeader) context.Context {
	h := headerCarrier(headers)
	return propagator.Extract(ctx, &h)
}

// WithTrace returns ctx carrying a stored traceparent (from the order row), so later
// work (the deadline sweeper, a redrive) joins the original trace.
func WithTrace(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return propagator.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}

// TraceOf returns ctx's traceparent, or "" if ctx carries no trace.
func TraceOf(ctx context.Context) string {
	m := propagation.MapCarrier{}
	propagator.Inject(ctx, m)
	return m["traceparent"]
}

// TraceID returns ctx's trace id, or "".
func TraceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		return sc.TraceID().String()
	}
	return ""
}

// InjectHTTP adds ctx's trace context to an outgoing request.
func InjectHTTP(ctx context.Context, h http.Header) {
	propagator.Inject(ctx, propagation.HeaderCarrier(h))
}

// Middleware starts a server span per request, joined to the caller's traceparent.
// The span is named after the route once the mux has matched it.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if skip(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		ctx := propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := tracer().Start(ctx, r.Method, trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(attribute.String("http.request.method", r.Method), attribute.String("url.path", r.URL.Path)))
		defer span.End()
		rec := &codeRecorder{ResponseWriter: w, code: 200}
		r = r.WithContext(ctx)
		next.ServeHTTP(rec, r)
		if r.Pattern != "" {
			span.SetName(r.Pattern)
			span.SetAttributes(attribute.String("http.route", r.Pattern))
		}
		span.SetAttributes(attribute.Int("http.response.status_code", rec.code))
		if rec.code >= 500 {
			span.SetStatus(codes.Error, http.StatusText(rec.code))
			slog.WarnContext(ctx, "server error", "route", r.Pattern, "code", rec.code) // carries trace_id and span_id
		}
	})
}

func skip(path string) bool { return path == "/metrics" || path == "/healthz" || path == "/readyz" }

type codeRecorder struct {
	http.ResponseWriter
	code int
}

func (c *codeRecorder) WriteHeader(code int) { c.code = code; c.ResponseWriter.WriteHeader(code) }

func (c *codeRecorder) Flush() {
	if f, ok := c.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Journey records the steps of a purchase as spans: one per store call, message or
// PSP call, with the ids that tie them together. Ids only: never a token or a secret.
type Journey struct{ service string }

// NewJourney returns the recorder of a service.
func NewJourney(service string) *Journey { return &Journey{service: service} }

// Rec records a step that started at start (zero: now) and ends now.
func (j *Journey) Rec(ctx context.Context, step, storeType, storeName, op string, ids map[string]string, result string, start time.Time) {
	j.RecAs(ctx, "", step, storeType, storeName, op, ids, result, start)
}

// RecAs records a step on behalf of peer (the mock PSP runs inside the worker).
func (j *Journey) RecAs(ctx context.Context, peer, step, storeType, storeName, op string, ids map[string]string, result string, start time.Time) {
	if !trace.SpanFromContext(ctx).IsRecording() && !trace.SpanContextFromContext(ctx).IsValid() {
		return // not part of any request or message: nothing to attach to
	}
	if start.IsZero() {
		start = time.Now()
	}
	kind := trace.SpanKindClient
	attrs := []attribute.KeyValue{attribute.String("ticketing.result", result)}
	switch storeType {
	case "kafka":
		kind = trace.SpanKindProducer
		attrs = append(attrs, attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", storeName),
			attribute.String("messaging.operation.name", op))
	case "http":
		attrs = append(attrs, attribute.String("http.route", storeName), attribute.String("ticketing.operation", op))
	default:
		attrs = append(attrs, attribute.String("db.system.name", dbName(storeType)),
			attribute.String("db.collection.name", storeName), attribute.String("db.operation.name", op))
	}
	if peer != "" {
		attrs = append(attrs, attribute.String("peer.service", peer))
	}
	for k, v := range ids {
		if v != "" {
			attrs = append(attrs, attribute.String("ticketing."+k, v))
		}
	}
	_, span := tracer().Start(ctx, step, trace.WithTimestamp(start), trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
	if strings.HasPrefix(result, "error") {
		span.SetStatus(codes.Error, result)
	}
	span.End()
}

func dbName(storeType string) string {
	if storeType == "postgres" {
		return "postgresql"
	}
	return storeType
}

// Result formats an outcome for a step.
func Result(err error, ok string) string {
	if err != nil {
		return "error: " + err.Error()
	}
	return ok
}

// SetupLogging makes slog write JSON with trace_id and span_id taken from the context
// of *Context calls, so a log line leads to its trace.
func SetupLogging() {
	slog.SetDefault(slog.New(traceHandler{slog.NewJSONHandler(os.Stdout, nil)}))
}

type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(a)}
}
func (h traceHandler) WithGroup(n string) slog.Handler { return traceHandler{h.Handler.WithGroup(n)} }

// Consume starts a consumer span for a record, joined to the producer's trace through
// the record's traceparent header. The caller ends it.
func Consume(ctx context.Context, rec *kgo.Record, group string) (context.Context, trace.Span) {
	return tracer().Start(FromKafka(ctx, rec.Headers), "process "+rec.Topic, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", rec.Topic),
			attribute.String("messaging.consumer.group.name", group), attribute.Int64("messaging.kafka.offset", rec.Offset),
			attribute.String("messaging.destination.partition.id", strconv.Itoa(int(rec.Partition))),
			attribute.String("messaging.kafka.message.key", string(rec.Key))))
}

// Fail marks ctx's span as failed.
func Fail(ctx context.Context, err error) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
}

// Span starts a span for an operation of its own (a switch change, a sweep).
func Span(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return tracer().Start(ctx, name, trace.WithAttributes(attrs...))
}

// Setup is SetupLogging plus Init from the environment: OTEL_EXPORTER_OTLP_ENDPOINT
// ("" = tracing off), TRACE_SAMPLE_RATIO (default 0.01) and TRACE_SLOW_MS (default 500).
// The returned function flushes the last spans; call it on shutdown.
func Setup(ctx context.Context, service string) func() {
	SetupLogging()
	ratio, err := strconv.ParseFloat(os.Getenv("TRACE_SAMPLE_RATIO"), 64)
	if err != nil {
		ratio = 0.01
	}
	slow, err := strconv.Atoi(os.Getenv("TRACE_SLOW_MS"))
	if err != nil {
		slow = 500
	}
	shutdown, err := Init(ctx, TraceConfig{Service: service, Endpoint: os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		SampleRatio: ratio, SlowAfter: time.Duration(slow) * time.Millisecond})
	if err != nil {
		slog.Error("tracing off", "err", err)
		return func() {}
	}
	return func() {
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = shutdown(c)
	}
}
