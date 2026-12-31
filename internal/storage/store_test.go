package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
)

func TestMemoryConformance(t *testing.T) { conformance(t, NewMemory()) }

// TestCassandraConformance runs against a real cluster when
// SENTINEL_CASSANDRA_TEST_HOSTS is set, e.g. "127.0.0.1".
func TestCassandraConformance(t *testing.T) {
	hosts := os.Getenv("SENTINEL_CASSANDRA_TEST_HOSTS")
	if hosts == "" {
		t.Skip("set SENTINEL_CASSANDRA_TEST_HOSTS to run against Cassandra")
	}
	cfg := CassandraConfig{Hosts: strings.Split(hosts, ","), Keyspace: "sentinel_test", LocalDC: "datacenter1",
		ReplicationFactor: 1, Timeout: 10 * time.Second, IncidentShards: 2}
	if err := Migrate(cfg); err != nil {
		t.Fatal(err)
	}
	c, err := NewCassandra(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	conformance(t, c)
}

func conformance(t *testing.T, s incident.Store) {
	ctx := context.Background()
	scope := "test-" + incident.NewClaimID()[:8]
	t0 := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	t.Run("incident CAS", func(t *testing.T) {
		inc := incident.Incident{Scope: scope, ID: "INC-1", State: incident.StateDetected, Version: 1, CreatedAt: t0, Summary: "s"}
		if ok, err := s.CreateIncident(ctx, inc); err != nil || !ok {
			t.Fatalf("create: %v %v", ok, err)
		}
		if ok, _ := s.CreateIncident(ctx, inc); ok {
			t.Fatal("second create applied")
		}
		got, err := s.GetIncident(ctx, scope, "INC-1")
		if err != nil || got.State != incident.StateDetected || got.Version != 1 {
			t.Fatalf("get: %+v %v", got, err)
		}
		got.State = incident.StatePendingSnapshot
		if ok, err := s.UpdateIncident(ctx, got, 1); err != nil || !ok {
			t.Fatalf("update: %v %v", ok, err)
		}
		if ok, _ := s.UpdateIncident(ctx, got, 1); ok {
			t.Fatal("update with stale version applied")
		}
		got, _ = s.GetIncident(ctx, scope, "INC-1")
		if got.Version != 2 || got.State != incident.StatePendingSnapshot {
			t.Fatalf("after update: %+v", got)
		}
		if _, err := s.GetIncident(ctx, scope, "missing"); err != incident.ErrNotFound {
			t.Fatalf("missing: %v", err)
		}
		list, err := s.ListIncidents(ctx, scope, t0, 10)
		if err != nil || len(list) != 1 || list[0].ID != "INC-1" {
			t.Fatalf("list: %+v %v", list, err)
		}
	})

	t.Run("timeline idempotent and ordered", func(t *testing.T) {
		evs := []incident.TimelineEvent{
			{ID: "b", Time: t0.Add(2 * time.Second), Kind: "K", Message: "second"},
			{ID: "a", Time: t0.Add(time.Second), Kind: "K", Message: "first"},
		}
		for _, e := range append(evs, evs...) {
			if err := s.AppendEvent(ctx, scope, "INC-1", e); err != nil {
				t.Fatal(err)
			}
		}
		tl, err := s.Timeline(ctx, scope, "INC-1", 10)
		if err != nil || len(tl) != 2 || tl[0].ID != "a" || tl[1].ID != "b" {
			t.Fatalf("timeline: %+v %v", tl, err)
		}
	})

	t.Run("fenced job lifecycle", func(t *testing.T) {
		key := incident.JobKey{Scope: scope, IncidentID: "INC-1", RecordKey: incident.JobRecordKey("snap-1", "m1")}
		job := incident.Job{JobKey: key, Status: incident.JobPending, Version: 1, SnapshotID: "snap-1",
			SnapshotCutoff: t0, ModelVersion: "m1", EnqueuedAt: t0}
		if ok, err := s.CreateJob(ctx, job); err != nil || !ok {
			t.Fatalf("create job: %v %v", ok, err)
		}
		if ok, _ := s.CreateJob(ctx, job); ok {
			t.Fatal("duplicate job created")
		}
		work, err := s.PendingWork(ctx, t0, 10)
		if err != nil || len(work) != 1 || work[0] != key {
			t.Fatalf("pending work: %+v %v", work, err)
		}
		j, err := s.GetJob(ctx, key)
		if err != nil || j.SnapshotID != "snap-1" || !j.SnapshotCutoff.Equal(t0) {
			t.Fatalf("get job: %+v %v", j, err)
		}
		claimA := incident.NewClaimID()
		if ok, err := s.ClaimJob(ctx, j, "A", claimA, t0, t0.Add(time.Second)); err != nil || !ok {
			t.Fatalf("claim A: %v %v", ok, err)
		}
		if ok, _ := s.ClaimJob(ctx, j, "B", incident.NewClaimID(), t0, t0.Add(time.Minute)); ok {
			t.Fatal("claim on stale version applied")
		}
		a, _ := s.GetJob(ctx, key)
		if a.ClaimID != claimA || a.Owner != "A" || a.FencingToken != 1 || a.Status != incident.JobRunning {
			t.Fatalf("after claim: %+v", a)
		}
		if ok, _ := s.ClaimJob(ctx, a, "B", incident.NewClaimID(), t0, t0.Add(time.Minute)); ok {
			t.Fatal("live lease stolen")
		}
		if ok, err := s.ClaimJob(ctx, a, "B", incident.NewClaimID(), t0.Add(2*time.Second), t0.Add(time.Minute)); err != nil || !ok {
			t.Fatalf("takeover after expiry: %v %v", ok, err)
		}
		b, _ := s.GetJob(ctx, key)
		if ok, _ := s.CompleteJob(ctx, key, a.FencingToken, a.Version, []byte("stale")); ok {
			t.Fatal("stale fence completed")
		}
		if ok, err := s.CompleteJob(ctx, key, b.FencingToken, b.Version, []byte("result")); err != nil || !ok {
			t.Fatalf("complete: %v %v", ok, err)
		}
		done, _ := s.GetJob(ctx, key)
		if done.Status != incident.JobCompleted || !done.PublicationPending || string(done.Payload) != "result" {
			t.Fatalf("completed job: %+v", done)
		}
		if ok, err := s.MarkPublished(ctx, key, done.Version); err != nil || !ok {
			t.Fatalf("mark published: %v %v", ok, err)
		}
		if ok, _ := s.MarkPublished(ctx, key, done.Version); ok {
			t.Fatal("double mark published")
		}
		if err := s.DeleteWork(ctx, done); err != nil {
			t.Fatal(err)
		}
		if work, _ := s.PendingWork(ctx, t0, 10); containsKey(work, key) {
			t.Fatal("work pointer not deleted")
		}
	})

	t.Run("snapshot roundtrip", func(t *testing.T) {
		snap := &graph.Snapshot{ID: graph.SnapshotID(scope, t0), Scope: scope, Cutoff: t0, SchemaVersion: 1,
			Nodes: []graph.Node{{Service: "api", Values: [][]float32{{1, 2}}, Mask: [][]bool{{true, false}}}}}
		if err := s.PutSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		got, err := s.GetSnapshot(ctx, scope, snap.ID, t0)
		if err != nil || got.ID != snap.ID || got.Nodes[0].Values[0][1] != 2 || got.Nodes[0].Mask[0][1] {
			t.Fatalf("snapshot: %+v %v", got, err)
		}
	})
}

func containsKey(keys []incident.JobKey, k incident.JobKey) bool {
	for _, x := range keys {
		if x == k {
			return true
		}
	}
	return false
}
