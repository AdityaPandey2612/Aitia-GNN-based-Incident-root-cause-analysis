// Command sentinel is the Sentinel control plane: telemetry ingestion and
// windowing, dependency-graph snapshots, the incident reconciler with fenced
// diagnosis jobs, and the read-only API.
//
//	go run ./cmd/sentinel                      # in-memory store
//	go run ./cmd/sentinel -store cassandra -cassandra-migrate
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/api"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/config"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/fallback"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/resilience"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/storage"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "sentinel:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.Load(args)
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, ready, closeStore, err := openStore(cfg, log)
	if err != nil {
		return err
	}
	defer closeStore()

	agg := telemetry.NewAggregator(cfg.Scope, cfg.DedupCapacity)
	pipeline := telemetry.NewPipeline(agg, cfg.IngestPartitions, cfg.IngestQueueDepth)
	engine := &graph.Engine{Agg: agg, MaxNodes: cfg.MaxGraphNodes}

	ranker := &inference.Composite{
		Fallback: fallback.New(),
		Budget:   cfg.ModelBudget,
		Breaker:  resilience.NewBreaker(5, 30*time.Second),
	}
	if cfg.ModelAddr != "" {
		// TODO(phase 2): gRPC RankRootCauses client generated from proto/sentinel/v1.
		log.Warn("model gRPC client not implemented yet; serving heuristic fallback", "model_addr", cfg.ModelAddr)
	}

	owner, _ := os.Hostname()
	rec := incident.NewReconciler(incident.Config{
		Owner:         fmt.Sprintf("%s-%d", owner, os.Getpid()),
		ModelVersion:  cfg.ModelVersion,
		Lease:         cfg.Lease,
		RankTimeout:   cfg.ModelBudget + time.Second, // model budget + fallback headroom
		MaxRankings:   cfg.MaxRankings,
		Workers:       cfg.Workers,
		QueueDepth:    1024,
		SweepInterval: cfg.SweepInterval,
		SweepLookback: cfg.SweepLookback,
	}, store, engine, ranker, log)

	srv := &api.Server{Store: store, Reconciler: rec, Pipeline: pipeline, Aggregator: agg,
		Scope: cfg.Scope, Ready: ready, Log: log}
	public := &http.Server{Addr: cfg.PublicAddr, Handler: srv.Public(), ReadHeaderTimeout: 5 * time.Second}
	internal := &http.Server{Addr: cfg.InternalAddr, Handler: srv.Internal(), ReadHeaderTimeout: 5 * time.Second}

	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	pipeline.Start(workCtx)
	recDone := make(chan struct{})
	go func() { rec.Run(workCtx); close(recDone) }()

	errc := make(chan error, 2)
	for _, s := range []*http.Server{public, internal} {
		go func(s *http.Server) {
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("listen %s: %w", s.Addr, err)
			}
		}(s)
	}
	log.Info("sentinel started", "scope", cfg.Scope, "store", cfg.Store,
		"public", cfg.PublicAddr, "internal", cfg.InternalAddr, "model_version", cfg.ModelVersion)

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err = <-errc:
		log.Error("server failed", "err", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = public.Shutdown(shutdownCtx)
	_ = internal.Shutdown(shutdownCtx)
	cancelWork()
	pipeline.Wait()
	<-recDone
	return err
}

func openStore(cfg config.Config, log *slog.Logger) (incident.Store, func(context.Context) error, func(), error) {
	if cfg.Store == "memory" {
		log.Warn("using in-memory store: state is lost on restart")
		return storage.NewMemory(), nil, func() {}, nil
	}
	ccfg := storage.CassandraConfig{
		Hosts: cfg.CassandraHosts, Keyspace: cfg.CassandraKeyspace, LocalDC: cfg.CassandraDC,
		ReplicationFactor: cfg.CassandraRF, Timeout: cfg.CassandraTimeout, IncidentShards: 1,
	}
	if cfg.CassandraMigrate {
		if err := storage.Migrate(ccfg); err != nil {
			return nil, nil, nil, fmt.Errorf("cassandra migrate: %w", err)
		}
		log.Info("cassandra schema applied", "keyspace", cfg.CassandraKeyspace, "rf", cfg.CassandraRF)
	}
	c, err := storage.NewCassandra(ccfg)
	if err != nil {
		return nil, nil, nil, err
	}
	return c, c.Ping, c.Close, nil
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
