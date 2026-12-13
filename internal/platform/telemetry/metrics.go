// Package telemetry holds the shared Prometheus metrics and the journey trace.
package telemetry

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Buckets above 2.5 s (5 s, 10 s) so an overloaded run shows its real tail
// instead of piling up in the top bucket.
var latencyBuckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

var depLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name: "dependency_duration_seconds", Help: "Latency of calls to Redis, Kafka, PostgreSQL, DynamoDB, PSP.",
	Buckets: latencyBuckets}, []string{"dep", "op", "ok"})

// LatencyBuckets returns the histogram buckets used for request latency.
func LatencyBuckets() []float64 { return append([]float64(nil), latencyBuckets...) }

// Observe records one dependency call.
func Observe(dep, op string, start time.Time, err error) {
	depLatency.WithLabelValues(dep, op, strconv.FormatBool(err == nil)).Observe(time.Since(start).Seconds())
}
