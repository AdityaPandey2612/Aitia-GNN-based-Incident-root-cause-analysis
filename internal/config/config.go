// Package config loads process configuration from flags with SENTINEL_*
// environment-variable defaults.
package config

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the sentinel process configuration.
type Config struct {
	Scope        string
	PublicAddr   string
	InternalAddr string
	LogLevel     string

	Store             string // "memory" or "cassandra"
	CassandraHosts    []string
	CassandraKeyspace string
	CassandraDC       string
	CassandraRF       int
	CassandraMigrate  bool
	CassandraTimeout  time.Duration

	IngestPartitions int
	IngestQueueDepth int
	DedupCapacity    int
	MaxGraphNodes    int

	ModelAddr     string // gRPC address of the model service; empty = fallback only
	ModelVersion  string
	ModelBudget   time.Duration
	Workers       int
	Lease         time.Duration
	MaxRankings   int
	SweepInterval time.Duration
	SweepLookback time.Duration
}

// Load parses args (without the program name).
func Load(args []string) (Config, error) {
	var c Config
	var hosts string
	fs := flag.NewFlagSet("sentinel", flag.ContinueOnError)
	fs.StringVar(&c.Scope, "scope", env("SCOPE", "shop"), "tenant/cluster scope owned by this process")
	fs.StringVar(&c.PublicAddr, "public-addr", env("PUBLIC_ADDR", ":8080"), "read-only API listen address")
	fs.StringVar(&c.InternalAddr, "internal-addr", env("INTERNAL_ADDR", "127.0.0.1:9090"), "private ingestion listen address")
	fs.StringVar(&c.LogLevel, "log-level", env("LOG_LEVEL", "info"), "debug|info|warn|error")
	fs.StringVar(&c.Store, "store", env("STORE", "memory"), "incident store: memory|cassandra")
	fs.StringVar(&hosts, "cassandra-hosts", env("CASSANDRA_HOSTS", "127.0.0.1"), "comma-separated contact points")
	fs.StringVar(&c.CassandraKeyspace, "cassandra-keyspace", env("CASSANDRA_KEYSPACE", "sentinel"), "keyspace")
	fs.StringVar(&c.CassandraDC, "cassandra-dc", env("CASSANDRA_DC", "datacenter1"), "local datacenter name")
	fs.IntVar(&c.CassandraRF, "cassandra-rf", envInt("CASSANDRA_RF", 1), "replication factor used by -cassandra-migrate")
	fs.BoolVar(&c.CassandraMigrate, "cassandra-migrate", envBool("CASSANDRA_MIGRATE", false), "create keyspace and tables on start")
	fs.DurationVar(&c.CassandraTimeout, "cassandra-timeout", envDur("CASSANDRA_TIMEOUT", 2*time.Second), "per-query timeout")
	fs.IntVar(&c.IngestPartitions, "ingest-partitions", envInt("INGEST_PARTITIONS", 4), "telemetry worker partitions")
	fs.IntVar(&c.IngestQueueDepth, "ingest-queue-depth", envInt("INGEST_QUEUE_DEPTH", 10000), "per-partition queue bound")
	fs.IntVar(&c.DedupCapacity, "dedup-capacity", envInt("DEDUP_CAPACITY", 500000), "remembered event IDs")
	fs.IntVar(&c.MaxGraphNodes, "max-graph-nodes", envInt("MAX_GRAPH_NODES", 200), "snapshot node limit")
	fs.StringVar(&c.ModelAddr, "model-addr", env("MODEL_ADDR", ""), "model gRPC address (empty: heuristic fallback only)")
	fs.StringVar(&c.ModelVersion, "model-version", env("MODEL_VERSION", "heuristic-v1"), "requested model version")
	fs.DurationVar(&c.ModelBudget, "model-budget", envDur("MODEL_BUDGET", 500*time.Millisecond), "model RPC deadline")
	fs.IntVar(&c.Workers, "workers", envInt("WORKERS", 4), "diagnosis workers")
	fs.DurationVar(&c.Lease, "lease", envDur("LEASE", 30*time.Second), "diagnosis job lease")
	fs.IntVar(&c.MaxRankings, "max-rankings", envInt("MAX_RANKINGS", 20), "max rankings per incident")
	fs.DurationVar(&c.SweepInterval, "sweep-interval", envDur("SWEEP_INTERVAL", 10*time.Second), "recovery sweep interval")
	fs.DurationVar(&c.SweepLookback, "sweep-lookback", envDur("SWEEP_LOOKBACK", 24*time.Hour), "work buckets scanned by the sweeper")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	for _, h := range strings.Split(hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.CassandraHosts = append(c.CassandraHosts, h)
		}
	}
	return c, c.validate()
}

func (c Config) validate() error {
	switch {
	case c.Scope == "":
		return fmt.Errorf("scope is required")
	case c.Store != "memory" && c.Store != "cassandra":
		return fmt.Errorf("store must be memory or cassandra")
	case c.Store == "cassandra" && len(c.CassandraHosts) == 0:
		return fmt.Errorf("cassandra-hosts is required")
	case c.Lease <= c.ModelBudget:
		return fmt.Errorf("lease (%s) must exceed model budget (%s)", c.Lease, c.ModelBudget)
	case c.IngestQueueDepth < 1 || c.IngestPartitions < 1 || c.Workers < 1:
		return fmt.Errorf("partitions, queue depth and workers must be positive")
	}
	return nil
}

func env(k, def string) string {
	if v, ok := os.LookupEnv("SENTINEL_" + k); ok {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(env(k, "")); err == nil {
		return n
	}
	return def
}

func envBool(k string, def bool) bool {
	if b, err := strconv.ParseBool(env(k, "")); err == nil {
		return b
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(env(k, "")); err == nil {
		return d
	}
	return def
}
