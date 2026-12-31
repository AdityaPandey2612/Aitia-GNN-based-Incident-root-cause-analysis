// Command experiment-runner runs a deterministic end-to-end smoke experiment:
// synthetic telemetry for a 6-service topology, an injected fault, an SLO
// alert, and diagnosis through the real reconciler with the in-memory store.
// Injection metadata is kept separate and never shown to the ranker.
//
//	go run ./cmd/experiment-runner -fault inventory-db -seed 7
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/fallback"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/sim"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/storage"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/telemetry"
)

func main() {
	faultSvc := flag.String("fault", "inventory-db", "service to inject the fault into ('' for none)")
	seed := flag.Uint64("seed", 7, "random seed")
	rps := flag.Int("rps", 20, "entry requests per second")
	latency := flag.Float64("latency-ms", 150, "injected latency")
	errRate := flag.Float64("error-rate", 0.3, "injected error probability")
	asJSON := flag.Bool("json", false, "print the diagnosis as JSON")
	post := flag.String("post", "", "internal address of a running sentinel (e.g. http://127.0.0.1:9090): send telemetry and the alert there instead of running in-process")
	flag.Parse()
	var err error
	if *post != "" {
		err = postToServer(*post, *faultSvc, *seed, *rps, *latency, *errRate)
	} else {
		err = run(*faultSvc, *seed, *rps, *latency, *errRate, *asJSON)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "experiment-runner:", err)
		os.Exit(1)
	}
}

const (
	scope    = "shop"
	duration = 6 * time.Minute
)

var start = time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

func simConfig(faultSvc string, seed uint64, rps int, latency, errRate float64) sim.Config {
	cfg := sim.Config{Scope: scope, Topology: sim.Shop(), Start: start, Duration: duration, RPS: rps, Seed: seed}
	if faultSvc != "" {
		cfg.Fault = &sim.Fault{Service: faultSvc, Start: start.Add(5 * time.Minute), LatencyMs: latency, ErrorRate: errRate}
	}
	return cfg
}

// postToServer replays the experiment against a live sentinel process.
func postToServer(addr, faultSvc string, seed uint64, rps int, latency, errRate float64) error {
	events := sim.Generate(simConfig(faultSvc, seed, rps, latency, errRate))
	client := &http.Client{Timeout: 10 * time.Second}
	send := func(path string, v any) error {
		body, err := json.Marshal(v)
		if err != nil {
			return err
		}
		for attempt := 0; ; attempt++ {
			resp, err := client.Post(strings.TrimRight(addr, "/")+path, "application/json", bytes.NewReader(body))
			if err != nil {
				return err
			}
			msg, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusTooManyRequests && attempt < 10 {
				time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond) // duplicates are deduplicated
				continue
			}
			if resp.StatusCode >= 300 {
				return fmt.Errorf("POST %s: %s: %s", path, resp.Status, msg)
			}
			return nil
		}
	}
	for i := 0; i < len(events); i += 2000 {
		if err := send("/internal/v1/telemetry", events[i:min(i+2000, len(events))]); err != nil {
			return err
		}
	}
	time.Sleep(500 * time.Millisecond) // let ingestion workers drain
	payload := map[string]any{"alerts": []map[string]any{{
		"status":      "firing",
		"labels":      map[string]string{"alertname": "CheckoutAvailabilityBurn", "scope": scope, "slo": "checkout-availability"},
		"annotations": map[string]string{"summary": "checkout error budget burning"},
		"startsAt":    start.Add(5*time.Minute + 30*time.Second),
		"fingerprint": fmt.Sprintf("exp-%d", seed),
	}}}
	if err := send("/internal/v1/alerts", payload); err != nil {
		return err
	}
	fmt.Printf("sent %d events and one firing alert to %s\n", len(events), addr)
	return nil
}

func run(faultSvc string, seed uint64, rps int, latency, errRate float64, asJSON bool) error {
	faultAt := start.Add(5 * time.Minute)
	events := sim.Generate(simConfig(faultSvc, seed, rps, latency, errRate))

	agg := telemetry.NewAggregator(scope, len(events)+1)
	for _, e := range events {
		if _, err := agg.Observe(e); err != nil {
			return err
		}
	}
	// Replay a slice of events to show deduplication is effective.
	for _, e := range events[:1000] {
		_, _ = agg.Observe(e)
	}

	store := storage.NewMemory()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ranker := &inference.Composite{Fallback: fallback.New(), Budget: 500 * time.Millisecond}
	rec := incident.NewReconciler(incident.Config{
		Owner: "experiment-runner", ModelVersion: "heuristic-v1", Lease: 30 * time.Second,
		RankTimeout: 2 * time.Second, MaxRankings: 5, Workers: 1, SweepInterval: time.Hour, SweepLookback: 2 * time.Hour,
	}, store, &graph.Engine{Agg: agg, MaxNodes: 200}, ranker, log)
	rec.Now = func() time.Time { return start.Add(duration) }

	ctx := context.Background()
	alertAt := faultAt.Add(30 * time.Second)
	id, err := rec.HandleAlert(ctx, incident.Alert{
		Scope: scope, Name: "CheckoutAvailabilityBurn", Fingerprint: "exp-" + fmt.Sprint(seed),
		SLO: "checkout-availability", Summary: "checkout error budget burning", StartsAt: alertAt, Firing: true,
	})
	if err != nil {
		return err
	}
	// Drive pending work synchronously instead of starting background workers.
	for h := alertAt.Truncate(time.Hour); !h.After(start.Add(duration)); h = h.Add(time.Hour) {
		keys, _ := store.PendingWork(ctx, h, 100)
		for _, k := range keys {
			if err := rec.Process(ctx, k); err != nil {
				return err
			}
		}
	}

	inc, err := store.GetIncident(ctx, scope, id)
	if err != nil {
		return err
	}
	job, err := store.GetJob(ctx, incident.JobKey{Scope: scope, IncidentID: id, RecordKey: inc.LatestJob})
	if err != nil {
		return err
	}
	var res inference.Result
	if err := json.Unmarshal(job.Payload, &res); err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{"incident": inc, "diagnosis": res, "ground_truth": faultSvc})
	}

	st := agg.Stats()
	fmt.Printf("events: accepted=%d duplicate=%d late=%d\n", st.Accepted, st.Duplicate, st.Late)
	fmt.Printf("incident %s state=%s rankings=%d\n", inc.ID, inc.State, inc.Rankings)
	fmt.Printf("diagnosis: status=%s method=%s calibrated=%v\n", res.Status, res.Method, res.Calibrated)
	rank := 0
	for i, c := range res.Candidates {
		mark := ""
		if c.Service == faultSvc {
			mark, rank = "  <- injected fault (ground truth)", i+1
		}
		fmt.Printf("  %d. %-14s score=%.3f%s\n", i+1, c.Service, c.Score, mark)
		for _, ev := range c.Evidence {
			fmt.Printf("       - %s\n", ev)
		}
	}
	if faultSvc != "" {
		if rank == 0 {
			fmt.Println("ground truth not in candidates")
		} else {
			fmt.Printf("ground truth rank: %d\n", rank)
		}
	}
	tl, _ := store.Timeline(ctx, scope, id, 100)
	fmt.Println("timeline:")
	for _, e := range tl {
		fmt.Printf("  %s %-20s %s\n", e.Time.Format(time.RFC3339), e.Kind, e.Message)
	}
	return nil
}
