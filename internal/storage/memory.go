// Package storage implements incident.Store for Apache Cassandra and for an
// in-memory backend with the same conditional-write semantics (tests, demo).
package storage

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
)

type incKey struct{ scope, id string }

type snapKey struct{ scope, id string }

type workKey struct {
	hour     time.Time
	shard    int
	enqueued time.Time
	job      incident.JobKey
}

// Memory is a goroutine-safe in-memory incident.Store.
type Memory struct {
	mu        sync.Mutex
	incidents map[incKey]incident.Incident
	events    map[incKey]map[string]incident.TimelineEvent // record_key -> event
	jobs      map[incident.JobKey]incident.Job
	work      map[workKey]struct{}
	snapshots map[snapKey]*graph.Snapshot
}

var _ incident.Store = (*Memory)(nil)

// NewMemory returns an empty store.
func NewMemory() *Memory {
	return &Memory{
		incidents: map[incKey]incident.Incident{},
		events:    map[incKey]map[string]incident.TimelineEvent{},
		jobs:      map[incident.JobKey]incident.Job{},
		work:      map[workKey]struct{}{},
		snapshots: map[snapKey]*graph.Snapshot{},
	}
}

func (m *Memory) CreateIncident(_ context.Context, inc incident.Incident) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := incKey{inc.Scope, inc.ID}
	if _, ok := m.incidents[k]; ok {
		return false, nil
	}
	m.incidents[k] = inc
	return true, nil
}

func (m *Memory) GetIncident(_ context.Context, scope, id string) (incident.Incident, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	inc, ok := m.incidents[incKey{scope, id}]
	if !ok {
		return incident.Incident{}, incident.ErrNotFound
	}
	return inc, nil
}

func (m *Memory) UpdateIncident(_ context.Context, inc incident.Incident, expected int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := incKey{inc.Scope, inc.ID}
	cur, ok := m.incidents[k]
	if !ok || cur.Version != expected {
		return false, nil
	}
	inc.Version = expected + 1
	m.incidents[k] = inc
	return true, nil
}

func (m *Memory) ListIncidents(_ context.Context, scope string, day time.Time, limit int) ([]incident.Summary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := day.UTC().Truncate(24 * time.Hour)
	var out []incident.Summary
	for _, inc := range m.incidents {
		if inc.Scope == scope && inc.CreatedAt.UTC().Truncate(24*time.Hour).Equal(d) {
			out = append(out, incident.Summary{Scope: scope, ID: inc.ID, CreatedAt: inc.CreatedAt, Summary: inc.Summary})
		}
	}
	sortSummaries(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) AppendEvent(_ context.Context, scope, id string, ev incident.TimelineEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := incKey{scope, id}
	if m.events[k] == nil {
		m.events[k] = map[string]incident.TimelineEvent{}
	}
	m.events[k][ev.RecordKey()] = ev
	return nil
}

func (m *Memory) Timeline(_ context.Context, scope, id string, limit int) ([]incident.TimelineEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	evs := m.events[incKey{scope, id}]
	keys := make([]string, 0, len(evs))
	for k := range evs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]incident.TimelineEvent, 0, len(keys))
	for _, k := range keys {
		if limit > 0 && len(out) == limit {
			break
		}
		out = append(out, evs[k])
	}
	return out, nil
}

func (m *Memory) CreateJob(_ context.Context, job incident.Job) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	created := false
	if _, ok := m.jobs[job.JobKey]; !ok {
		m.jobs[job.JobKey] = job
		created = true
	}
	m.work[workPointer(job)] = struct{}{} // idempotent projection repair
	return created, nil
}

func (m *Memory) GetJob(_ context.Context, key incident.JobKey) (incident.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[key]
	if !ok {
		return incident.Job{}, incident.ErrNotFound
	}
	j.Payload = append([]byte(nil), j.Payload...)
	return j, nil
}

func (m *Memory) ClaimJob(_ context.Context, obs incident.Job, owner, claimID string, now, leaseUntil time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[obs.JobKey]
	if !ok || j.Version != obs.Version {
		return false, nil
	}
	claimable := j.Status == incident.JobPending ||
		(j.Status == incident.JobRunning && j.LeaseUntil.Before(now))
	if !claimable {
		return false, nil
	}
	j.Status, j.Owner, j.ClaimID, j.LeaseUntil = incident.JobRunning, owner, claimID, leaseUntil
	j.FencingToken = obs.FencingToken + 1
	j.Version = obs.Version + 1
	m.jobs[obs.JobKey] = j
	return true, nil
}

func (m *Memory) CompleteJob(_ context.Context, key incident.JobKey, fence, version int64, payload []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[key]
	if !ok || j.FencingToken != fence || j.Status != incident.JobRunning || j.Version != version {
		return false, nil
	}
	j.Status, j.Payload, j.PublicationPending, j.Version = incident.JobCompleted, append([]byte(nil), payload...), true, version+1
	m.jobs[key] = j
	return true, nil
}

func (m *Memory) MarkPublished(_ context.Context, key incident.JobKey, version int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[key]
	if !ok || j.Version != version || !j.PublicationPending {
		return false, nil
	}
	j.PublicationPending, j.Version = false, version+1
	m.jobs[key] = j
	return true, nil
}

func (m *Memory) PendingWork(_ context.Context, hour time.Time, limit int) ([]incident.JobKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := hour.UTC().Truncate(time.Hour)
	var ws []workKey
	for w := range m.work {
		if w.hour.Equal(h) {
			ws = append(ws, w)
		}
	}
	sort.Slice(ws, func(i, j int) bool {
		if !ws[i].enqueued.Equal(ws[j].enqueued) {
			return ws[i].enqueued.Before(ws[j].enqueued)
		}
		return ws[i].job.String() < ws[j].job.String()
	})
	out := make([]incident.JobKey, 0, len(ws))
	for _, w := range ws {
		if limit > 0 && len(out) == limit {
			break
		}
		out = append(out, w.job)
	}
	return out, nil
}

func (m *Memory) DeleteWork(_ context.Context, job incident.Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.work, workPointer(job))
	return nil
}

func (m *Memory) PutSnapshot(_ context.Context, s *graph.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snapshots[snapKey{s.Scope, s.ID}] = s
	return nil
}

func (m *Memory) GetSnapshot(_ context.Context, scope, id string, _ time.Time) (*graph.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.snapshots[snapKey{scope, id}]
	if !ok {
		return nil, incident.ErrNotFound
	}
	return s, nil
}

func workPointer(j incident.Job) workKey {
	return workKey{
		hour:     j.EnqueuedAt.UTC().Truncate(time.Hour),
		shard:    incident.WorkShard(j.JobKey),
		enqueued: j.EnqueuedAt.UTC(),
		job:      j.JobKey,
	}
}

func sortSummaries(s []incident.Summary) {
	sort.Slice(s, func(i, j int) bool {
		if !s[i].CreatedAt.Equal(s[j].CreatedAt) {
			return s[i].CreatedAt.After(s[j].CreatedAt)
		}
		return strings.Compare(s[i].ID, s[j].ID) < 0
	})
}
