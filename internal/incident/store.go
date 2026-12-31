package incident

import (
	"context"
	"time"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
)

// Store is the authoritative incident/job datastore. Implementations must
// make every method that returns "applied" a conditional write (Cassandra
// LWT at LOCAL_SERIAL), and every other write idempotent.
type Store interface {
	// CreateIncident inserts the META row if absent and its day projection.
	CreateIncident(ctx context.Context, inc Incident) (created bool, err error)
	GetIncident(ctx context.Context, scope, id string) (Incident, error)
	// UpdateIncident replaces META if its version still equals expectedVersion;
	// the stored version becomes expectedVersion+1.
	UpdateIncident(ctx context.Context, inc Incident, expectedVersion int64) (applied bool, err error)
	ListIncidents(ctx context.Context, scope string, day time.Time, limit int) ([]Summary, error)

	AppendEvent(ctx context.Context, scope, incidentID string, ev TimelineEvent) error
	Timeline(ctx context.Context, scope, incidentID string, limit int) ([]TimelineEvent, error)

	// CreateJob inserts the job if absent and writes its work pointer.
	CreateJob(ctx context.Context, job Job) (created bool, err error)
	GetJob(ctx context.Context, key JobKey) (Job, error)
	// ClaimJob sets RUNNING with fencing token observed.FencingToken+1 if the
	// row still has observed.Version and is pending or lease-expired at now.
	ClaimJob(ctx context.Context, observed Job, owner, claimID string, now, leaseUntil time.Time) (applied bool, err error)
	// CompleteJob stores the result and publication intent if the fence holds.
	CompleteJob(ctx context.Context, key JobKey, fencingToken, version int64, payload []byte) (applied bool, err error)
	// MarkPublished clears publication_pending if version still matches.
	MarkPublished(ctx context.Context, key JobKey, version int64) (applied bool, err error)
	// PendingWork lists work pointers for one hour bucket, across all shards.
	PendingWork(ctx context.Context, hour time.Time, limit int) ([]JobKey, error)
	DeleteWork(ctx context.Context, job Job) error

	PutSnapshot(ctx context.Context, s *graph.Snapshot) error
	GetSnapshot(ctx context.Context, scope, id string, cutoff time.Time) (*graph.Snapshot, error)
}
