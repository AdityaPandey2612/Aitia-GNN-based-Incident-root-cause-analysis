package fallback

import (
	"context"
	"testing"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/sim"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

func snapshot(t *testing.T, fault *sim.Fault, seed uint64) *graph.Snapshot {
	t.Helper()
	start := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	if fault != nil {
		fault.Start = start.Add(5 * time.Minute)
	}
	evs := sim.Generate(sim.Config{Scope: "shop", Topology: sim.Shop(), Start: start,
		Duration: 6 * time.Minute, RPS: 10, Seed: seed, Fault: fault})
	agg := telemetry.NewAggregator("shop", len(evs))
	for _, e := range evs {
		if _, err := agg.Observe(e); err != nil {
			t.Fatal(err)
		}
	}
	s, err := graph.Build(agg, agg.Watermark(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHeuristicRanksInjectedRootFirst(t *testing.T) {
	for _, svc := range []string{"inventory-db", "payment", "catalog", "checkout", "inventory"} {
		for seed := uint64(1); seed <= 3; seed++ {
			s := snapshot(t, &sim.Fault{Service: svc, LatencyMs: 150, ErrorRate: 0.3}, seed)
			res, err := New().Rank(context.Background(), s)
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != inference.StatusFallback || len(res.Candidates) == 0 || res.Candidates[0].Service != svc {
				t.Errorf("fault %s seed %d: got %+v", svc, seed, res.Candidates)
			}
		}
	}
}

func TestHeuristicAbstainsWithoutFault(t *testing.T) {
	res, err := New().Rank(context.Background(), snapshot(t, nil, 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != inference.StatusAbstained {
		t.Fatalf("want abstain, got %s %+v", res.Status, res.Candidates)
	}
}
