package telemetry

import "time"

// Window geometry from the design: 5 s buckets, 10 s allowed lateness and a
// 5 minute ring buffer of 60 observations per service.
const (
	BucketWidth = 5 * time.Second
	Lateness    = 10 * time.Second
	WindowSlots = 60
	// IdleTimeout excludes silent services from the watermark.
	IdleTimeout = time.Minute
	// EdgeHorizonSlots is how many recent buckets edge statistics summarize.
	EdgeHorizonSlots = 12
	// EdgeTTL is how long an unobserved dependency stays in the graph.
	EdgeTTL = 15 * time.Minute
	// maxSamples bounds the per-bucket latency reservoir used for percentiles.
	maxSamples = 256
)

// FeatureNames is the ordered node feature vector (F = 24). Span-derived
// features are computed by the aggregator; the rest are filled from metric
// events whose metric name matches. Missing values are masked, never invented.
var FeatureNames = []string{
	"request_rate", "error_rate", "timeout_rate",
	"latency_mean_ms", "latency_max_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms",
	"cpu_util", "memory_util", "restarts", "ready",
	"net_rx_bytes", "net_tx_bytes",
	"queue_depth", "pool_saturation", "disk_saturation",
	"log_error_rate", "slo_burn", "anomaly_score",
	"inflight", "gc_pause_ms", "thread_saturation", "conn_errors",
}

// EdgeFeatureNames is the ordered edge feature vector.
var EdgeFeatureNames = []string{
	"calls_per_s", "error_rate", "timeout_rate",
	"latency_mean_ms", "latency_max_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms",
	"observations", "age_s",
}

// NumFeatures and NumEdgeFeatures are the feature widths.
var (
	NumFeatures     = len(FeatureNames)
	NumEdgeFeatures = len(EdgeFeatureNames)
)

var featureIndex = func() map[string]int {
	m := make(map[string]int, len(FeatureNames))
	for i, n := range FeatureNames {
		m[n] = i
	}
	return m
}()

// FeatureIndex returns the position of a node feature, or -1.
func FeatureIndex(name string) int {
	if i, ok := featureIndex[name]; ok {
		return i
	}
	return -1
}

// Indices of span-derived features, used by the aggregator.
const (
	fRequestRate = iota
	fErrorRate
	fTimeoutRate
	fLatencyMean
	fLatencyMax
	fLatencyP50
	fLatencyP95
	fLatencyP99
)
