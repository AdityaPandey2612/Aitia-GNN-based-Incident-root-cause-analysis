package incident_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/storage"
)

var t0 = time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

type fixedSnap struct{ s *graph.Snapshot }

func (f fixedSnap) Snapshot(context.Context) (*graph.Snapshot, error) { return f.s, nil }

type stubRanker struct{}

func (stubRanker) Name() string { return "stub" }
func (stubRanker) Rank(_ context.Context, s *graph.Snapshot) (inference.Result, error) {
	return inference.Result{SnapshotID: s.ID, Method: "stub", Status: inference.StatusFallback,
		Candidates: []inference.Candidate{{Service: "db", Score: 1}}}, nil
}

func setup(t *testing.T) (*incident.Reconciler, *storage.Memory) {
	t.Helper()
	snap := &graph.Snapshot{ID: graph.SnapshotID("shop", t0), Scope: "shop", Cutoff: t0,
		Nodes: []graph.Node{{Service: "api"}, {Service: "db"}}}
	store := storage.NewMemory()
	rec := incident.NewReconciler(incident.Config{Owner: "w1", ModelVersion: "m1", Lease: 30 * time.Second,
		RankTimeout: time.Second, MaxRankings: 3, SweepLookback: 2 * time.Hour},
		store, fixedSnap{snap}, stubRanker{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec.Now = func() time.Time { return t0.Add(time.Minute) }
	return rec, store
}

func alert(firing bool) incident.Alert {
	return incident.Alert{Scope: "shop", Name: "CheckoutBurn", Fingerprint: "fp", StartsAt: t0, Firing: firing}
}

func drain(t *testing.T, rec *incident.Reconciler, store *storage.Memory) {
	t.Helper()
	keys, err := store.PendingWork(context.Background(), t0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if err := rec.Process(context.Background(), k); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRepeatedAlertsAreIdempotent(t *testing.T) {
	rec, store := setup(t)
	ctx := context.Background()
	id1, err := rec.HandleAlert(ctx, alert(true))
	if err != nil {
		t.Fatal(err)
	}
	id2, _ := rec.HandleAlert(ctx, alert(true))
	if id1 != id2 {
		t.Fatalf("ids differ: %s %s", id1, id2)
	}
	keys, _ := store.PendingWork(ctx, t0, 100)
	if len(keys) != 1 {
		t.Fatalf("want 1 job, got %d", len(keys))
	}
	drain(t, rec, store)
	drain(t, rec, store) // re-processing a published job is a no-op

	inc, _ := store.GetIncident(ctx, "shop", id1)
	if inc.State != incident.StatePublished || inc.Rankings != 1 {
		t.Fatalf("incident = %+v", inc)
	}
	tl, _ := store.Timeline(ctx, "shop", id1, 100)
	if len(tl) != 2 {
		t.Fatalf("timeline has %d events, want 2: %+v", len(tl), tl)
	}
	if left, _ := store.PendingWork(ctx, t0, 100); len(left) != 0 {
		t.Fatalf("work pointer not cleared: %v", left)
	}
	if _, err := rec.HandleAlert(ctx, alert(false)); err != nil {
		t.Fatal(err)
	}
	if inc, _ = store.GetIncident(ctx, "shop", id1); inc.State != incident.StateClosed {
		t.Fatalf("not closed: %s", inc.State)
	}
}

func TestStaleWorkerCannotComplete(t *testing.T) {
	_, store := setup(t)
	ctx := context.Background()
	key := incident.JobKey{Scope: "shop", IncidentID: "INC-1", RecordKey: incident.JobRecordKey("snap", "m1")}
	if _, err := store.CreateJob(ctx, incident.Job{JobKey: key, Status: incident.JobPending, Version: 1, EnqueuedAt: t0}); err != nil {
		t.Fatal(err)
	}
	// Worker A claims with a short lease.
	j, _ := store.GetJob(ctx, key)
	if ok, _ := store.ClaimJob(ctx, j, "A", incident.NewClaimID(), t0, t0.Add(time.Second)); !ok {
		t.Fatal("A claim failed")
	}
	a, _ := store.GetJob(ctx, key)

	// Concurrent claim on the stale version is denied.
	if ok, _ := store.ClaimJob(ctx, j, "B", incident.NewClaimID(), t0, t0.Add(time.Minute)); ok {
		t.Fatal("claim on stale version applied")
	}
	// Live lease cannot be stolen.
	if ok, _ := store.ClaimJob(ctx, a, "B", incident.NewClaimID(), t0, t0.Add(time.Minute)); ok {
		t.Fatal("live lease stolen")
	}
	// After expiry, B takes over and the fence advances.
	if ok, _ := store.ClaimJob(ctx, a, "B", incident.NewClaimID(), t0.Add(2*time.Second), t0.Add(time.Minute)); !ok {
		t.Fatal("B claim after expiry failed")
	}
	b, _ := store.GetJob(ctx, key)
	if b.FencingToken != a.FencingToken+1 {
		t.Fatalf("fence %d -> %d", a.FencingToken, b.FencingToken)
	}
	payload, _ := json.Marshal(map[string]string{"by": "A"})
	if ok, _ := store.CompleteJob(ctx, key, a.FencingToken, a.Version, payload); ok {
		t.Fatal("stale worker A completed the job")
	}
	if ok, _ := store.CompleteJob(ctx, key, b.FencingToken, b.Version, payload); !ok {
		t.Fatal("current worker B could not complete")
	}
	done, _ := store.GetJob(ctx, key)
	if done.Status != incident.JobCompleted || !done.PublicationPending {
		t.Fatalf("job = %+v", done)
	}
	if ok, _ := store.MarkPublished(ctx, key, done.Version); !ok {
		t.Fatal("mark published failed")
	}
	if ok, _ := store.MarkPublished(ctx, key, done.Version); ok {
		t.Fatal("double publication marked")
	}
}

func TestLifecycleTransitions(t *testing.T) {
	legal := [][2]incident.State{
		{incident.StateDetected, incident.StatePendingSnapshot},
		{incident.StateDiagnosing, incident.StateFallback},
		{incident.StatePublished, incident.StateDiagnosing},
		{incident.StatePublished, incident.StateClosed},
	}
	for _, p := range legal {
		if !incident.CanTransition(p[0], p[1]) {
			t.Errorf("%s -> %s should be legal", p[0], p[1])
		}
	}
	if incident.CanTransition(incident.StateDetected, incident.StatePublished) ||
		incident.CanTransition(incident.StateClosed, incident.StateDiagnosing) {
		t.Error("illegal transition allowed")
	}
}
