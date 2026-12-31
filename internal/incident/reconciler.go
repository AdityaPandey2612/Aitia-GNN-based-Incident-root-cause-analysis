package incident

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/inference"
)

// ErrIllegalTransition is returned when a lifecycle edge is not allowed.
var ErrIllegalTransition = errors.New("illegal incident transition")

// SnapshotSource provides the latest closed snapshot.
type SnapshotSource interface {
	Snapshot(ctx context.Context) (*graph.Snapshot, error)
}

// Config tunes the reconciler.
type Config struct {
	Owner         string        // stable worker identity
	ModelVersion  string        // requested model version, part of the job key
	Lease         time.Duration // job lease; must exceed RankTimeout
	RankTimeout   time.Duration
	MaxRankings   int // bound on rankings per incident
	Workers       int
	QueueDepth    int
	SweepInterval time.Duration
	SweepLookback time.Duration
}

// Alert is a normalized Alertmanager alert.
type Alert struct {
	Scope       string
	Name        string
	Fingerprint string
	SLO         string
	Summary     string
	StartsAt    time.Time
	Firing      bool
}

// Stats are reconciler counters.
type Stats struct {
	Claimed         uint64 `json:"claimed"`
	ClaimConflicts  uint64 `json:"claim_conflicts"`
	StaleCompletion uint64 `json:"stale_completions"`
	Published       uint64 `json:"published"`
	Fallbacks       uint64 `json:"fallbacks"`
	Abstentions     uint64 `json:"abstentions"`
	QueueFull       uint64 `json:"queue_full"`
}

// Reconciler turns alerts into diagnosis jobs and drives them to terminal,
// published results. It is safe to run several reconcilers against one Store.
type Reconciler struct {
	cfg    Config
	store  Store
	snaps  SnapshotSource
	ranker inference.Ranker
	log    *slog.Logger
	Now    func() time.Time

	queue    chan JobKey
	inflight sync.Map

	claimed, conflicts, stale, published, fallbacks, abstained, queueFull atomic.Uint64
}

// NewReconciler wires a reconciler.
func NewReconciler(cfg Config, store Store, snaps SnapshotSource, ranker inference.Ranker, log *slog.Logger) *Reconciler {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.QueueDepth < 1 {
		cfg.QueueDepth = 64
	}
	return &Reconciler{cfg: cfg, store: store, snaps: snaps, ranker: ranker, log: log,
		Now: time.Now, queue: make(chan JobKey, cfg.QueueDepth)}
}

// Stats returns counters.
func (r *Reconciler) Stats() Stats {
	return Stats{
		Claimed: r.claimed.Load(), ClaimConflicts: r.conflicts.Load(), StaleCompletion: r.stale.Load(),
		Published: r.published.Load(), Fallbacks: r.fallbacks.Load(), Abstentions: r.abstained.Load(),
		QueueFull: r.queueFull.Load(),
	}
}

// Run starts workers and the recovery sweeper; it blocks until ctx is done.
func (r *Reconciler) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case k := <-r.queue:
					if err := r.Process(ctx, k); err != nil && ctx.Err() == nil {
						r.log.Warn("diagnosis job failed; sweeper will retry", "job", k.String(), "err", err)
					}
				}
			}
		}()
	}
	t := time.NewTicker(r.cfg.SweepInterval)
	defer t.Stop()
	r.Sweep(ctx)
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-t.C:
			r.Sweep(ctx)
		}
	}
}

func (r *Reconciler) enqueue(k JobKey) {
	select {
	case r.queue <- k:
	default:
		r.queueFull.Add(1) // durable work pointer keeps it recoverable
	}
}

// Sweep re-enqueues unfinished work from retained work-hour buckets.
func (r *Reconciler) Sweep(ctx context.Context) {
	now := r.Now().UTC()
	for h := now.Truncate(time.Hour); !h.Before(now.Add(-r.cfg.SweepLookback)); h = h.Add(-time.Hour) {
		keys, err := r.store.PendingWork(ctx, h, 500)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Warn("sweep failed", "hour", h, "err", err)
			}
			return
		}
		for _, k := range keys {
			r.enqueue(k)
		}
	}
}

// HandleAlert is idempotent for repeated notifications of the same alert.
func (r *Reconciler) HandleAlert(ctx context.Context, a Alert) (string, error) {
	if a.Scope == "" || a.Name == "" || a.StartsAt.IsZero() {
		return "", fmt.Errorf("alert needs scope, name and startsAt")
	}
	id := IncidentID(a.Scope, a.Name, a.Fingerprint, a.StartsAt)
	if !a.Firing {
		return id, r.resolve(ctx, a, id)
	}
	inc := Incident{
		Scope: a.Scope, ID: id, State: StateDetected, Version: 1,
		AlertName: a.Name, Fingerprint: a.Fingerprint, SLO: a.SLO,
		Summary: a.Summary, CreatedAt: a.StartsAt.UTC(),
	}
	if _, err := r.store.CreateIncident(ctx, inc); err != nil {
		return id, fmt.Errorf("create incident: %w", err)
	}
	if err := r.store.AppendEvent(ctx, a.Scope, id, TimelineEvent{
		ID: "alert-fired", Time: a.StartsAt.UTC(), Kind: "ALERT_FIRED",
		Message: fmt.Sprintf("%s fired: %s", a.Name, a.Summary),
	}); err != nil {
		return id, err
	}
	return id, r.requestDiagnosis(ctx, a.Scope, id)
}

func (r *Reconciler) resolve(ctx context.Context, a Alert, id string) error {
	err := r.transition(ctx, a.Scope, id, StateClosed, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if errors.Is(err, ErrIllegalTransition) {
		r.log.Info("alert resolved before diagnosis was published; leaving open", "incident", id)
		return nil
	}
	if err != nil {
		return err
	}
	return r.store.AppendEvent(ctx, a.Scope, id, TimelineEvent{
		ID: "alert-resolved", Time: r.Now().UTC(), Kind: "SLO_RECOVERED", Message: a.Name + " resolved",
	})
}

func (r *Reconciler) requestDiagnosis(ctx context.Context, scope, id string) error {
	inc, err := r.store.GetIncident(ctx, scope, id)
	if err != nil {
		return err
	}
	if inc.State == StateClosed {
		return nil
	}
	if r.cfg.MaxRankings > 0 && inc.Rankings >= r.cfg.MaxRankings {
		r.log.Info("ranking budget exhausted", "incident", id, "rankings", inc.Rankings)
		return nil
	}
	if inc.State == StateDetected {
		if err := r.transition(ctx, scope, id, StatePendingSnapshot, nil); err != nil && !errors.Is(err, ErrIllegalTransition) {
			return err
		}
	}

	snap, err := r.snaps.Snapshot(ctx)
	if err != nil {
		r.log.Warn("no snapshot for diagnosis", "incident", id, "err", err)
		ev := TimelineEvent{ID: "no-snapshot", Time: r.Now().UTC(), Kind: "DIAGNOSIS_UNAVAILABLE",
			Message: "diagnosis unavailable: " + err.Error()}
		if aerr := r.store.AppendEvent(ctx, scope, id, ev); aerr != nil {
			return aerr
		}
		if terr := r.transition(ctx, scope, id, StateAbstained, nil); terr == nil {
			_ = r.transition(ctx, scope, id, StatePublished, nil)
		}
		return nil
	}
	if err := r.store.PutSnapshot(ctx, snap); err != nil {
		return fmt.Errorf("persist snapshot: %w", err)
	}

	job := Job{
		JobKey:         JobKey{Scope: scope, IncidentID: id, RecordKey: JobRecordKey(snap.ID, r.cfg.ModelVersion)},
		Status:         JobPending,
		Version:        1,
		SnapshotID:     snap.ID,
		SnapshotCutoff: snap.Cutoff,
		ModelVersion:   r.cfg.ModelVersion,
		EnqueuedAt:     snap.Cutoff, // deterministic, never the retry time
	}
	created, err := r.store.CreateJob(ctx, job)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	if created {
		if err := r.mutate(ctx, scope, id, func(i *Incident) error { i.Rankings++; return nil }); err != nil {
			return err
		}
	}
	r.enqueue(job.JobKey)
	return nil
}

// Process drives one job: claim, rank, fenced completion, publication.
func (r *Reconciler) Process(ctx context.Context, key JobKey) error {
	if _, busy := r.inflight.LoadOrStore(key, struct{}{}); busy {
		return nil
	}
	defer r.inflight.Delete(key)

	job, err := r.store.GetJob(ctx, key)
	if err != nil {
		return err
	}
	now := r.Now().UTC()
	switch job.Status {
	case JobCompleted:
		if job.PublicationPending {
			return r.publish(ctx, job)
		}
		return r.store.DeleteWork(ctx, job)
	case JobRunning:
		if now.Before(job.LeaseUntil) {
			return nil // another worker holds a live lease
		}
	}

	claimID := NewClaimID()
	applied, err := r.store.ClaimJob(ctx, job, r.cfg.Owner, claimID, now, now.Add(r.cfg.Lease))
	if err != nil {
		// Ambiguous outcome: re-read serially and reconcile our claim ID.
		r.log.Warn("ambiguous claim; reconciling", "job", key.String(), "err", err)
	} else if !applied {
		r.conflicts.Add(1)
		return nil
	}
	job, rerr := r.store.GetJob(ctx, key)
	if rerr != nil {
		return errors.Join(err, rerr)
	}
	if job.ClaimID != claimID || job.Status != JobRunning {
		r.conflicts.Add(1)
		return nil
	}
	r.claimed.Add(1)

	if err := r.transition(ctx, key.Scope, key.IncidentID, StateDiagnosing, nil); err != nil && !errors.Is(err, ErrIllegalTransition) {
		return err
	}

	res := r.rank(ctx, job)
	payload, err := json.Marshal(res)
	if err != nil {
		return err
	}
	applied, err = r.store.CompleteJob(ctx, key, job.FencingToken, job.Version, payload)
	if err != nil {
		cur, rerr := r.store.GetJob(ctx, key)
		if rerr != nil || cur.Status != JobCompleted || cur.FencingToken != job.FencingToken {
			return errors.Join(err, rerr)
		}
		job = cur
	} else if !applied {
		r.stale.Add(1)
		r.log.Warn("stale worker denied completion", "job", key.String(), "fence", job.FencingToken)
		return nil
	} else {
		job.Status, job.Payload, job.PublicationPending, job.Version = JobCompleted, payload, true, job.Version+1
	}
	return r.publish(ctx, job)
}

func (r *Reconciler) rank(ctx context.Context, job Job) inference.Result {
	snap, err := r.store.GetSnapshot(ctx, job.Scope, job.SnapshotID, job.SnapshotCutoff)
	if err != nil {
		return inference.Result{SnapshotID: job.SnapshotID, Method: "none", Status: inference.StatusAbstained,
			Reason: "snapshot unavailable: " + err.Error(), CompletedAt: r.Now().UTC()}
	}
	rctx, cancel := context.WithTimeout(ctx, r.cfg.RankTimeout)
	defer cancel()
	res, err := r.ranker.Rank(rctx, snap)
	if err != nil {
		return inference.Result{SnapshotID: job.SnapshotID, Method: r.ranker.Name(), Status: inference.StatusAbstained,
			Reason: "ranking failed: " + err.Error(), CompletedAt: r.Now().UTC()}
	}
	res.CompletedAt = r.Now().UTC() // the reconciler owns the clock
	return res
}

// publish projects a committed result. Every write is idempotent, so a crash
// before MarkPublished only causes a repeat delivery.
func (r *Reconciler) publish(ctx context.Context, job Job) error {
	var res inference.Result
	if err := json.Unmarshal(job.Payload, &res); err != nil {
		return fmt.Errorf("decode job payload: %w", err)
	}
	target := StateAbstained
	switch res.Status {
	case inference.StatusRanked:
		target = StateRanked
	case inference.StatusFallback:
		target = StateFallback
	}
	if err := r.transition(ctx, job.Scope, job.IncidentID, target, nil); err != nil && !errors.Is(err, ErrIllegalTransition) {
		return err
	}
	if err := r.store.AppendEvent(ctx, job.Scope, job.IncidentID, TimelineEvent{
		ID:      "pub-" + job.SnapshotID + "-" + job.ModelVersion,
		Time:    res.CompletedAt,
		Kind:    "DIAGNOSIS_PUBLISHED",
		Message: describe(res),
	}); err != nil {
		return err
	}
	err := r.transition(ctx, job.Scope, job.IncidentID, StatePublished, func(i *Incident) { i.LatestJob = job.RecordKey })
	if err != nil && !errors.Is(err, ErrIllegalTransition) {
		return err
	}
	applied, err := r.store.MarkPublished(ctx, job.JobKey, job.Version)
	if err != nil {
		return err
	}
	if applied {
		r.published.Add(1)
		switch res.Status {
		case inference.StatusFallback:
			r.fallbacks.Add(1)
		case inference.StatusAbstained:
			r.abstained.Add(1)
		}
	}
	return r.store.DeleteWork(ctx, job)
}

func describe(res inference.Result) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s via %s", res.Status, res.Method)
	if len(res.Candidates) > 0 {
		b.WriteString(": ")
		for i, c := range res.Candidates {
			if i == 3 {
				break
			}
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%s (%.2f)", c.Service, c.Score)
		}
	}
	if res.Reason != "" {
		fmt.Fprintf(&b, " [%s]", res.Reason)
	}
	return b.String()
}

// mutate applies fn under optimistic concurrency, retrying on conflict.
func (r *Reconciler) mutate(ctx context.Context, scope, id string, fn func(*Incident) error) error {
	for attempt := 0; attempt < 5; attempt++ {
		inc, err := r.store.GetIncident(ctx, scope, id)
		if err != nil {
			return err
		}
		expected := inc.Version
		if err := fn(&inc); err != nil {
			return err
		}
		inc.Version = expected + 1
		applied, err := r.store.UpdateIncident(ctx, inc, expected)
		if err != nil {
			return err
		}
		if applied {
			return nil
		}
	}
	return fmt.Errorf("incident %s: too many concurrent updates", id)
}

func (r *Reconciler) transition(ctx context.Context, scope, id string, to State, also func(*Incident)) error {
	return r.mutate(ctx, scope, id, func(i *Incident) error {
		if !CanTransition(i.State, to) {
			return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, i.State, to)
		}
		i.State = to
		if also != nil {
			also(i)
		}
		return nil
	})
}
