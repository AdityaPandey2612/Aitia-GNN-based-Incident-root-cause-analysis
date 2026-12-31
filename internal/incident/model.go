// Package incident owns the incident lifecycle and crash-recoverable
// diagnosis jobs. The datastore (via Store) is the sole authority for job
// ownership: workers claim jobs with conditional writes, carry a fencing
// token, and complete jobs only if their token is still current.
package incident

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"time"
)

// State is the incident lifecycle state.
type State string

const (
	StateDetected        State = "DETECTED"
	StatePendingSnapshot State = "PENDING_SNAPSHOT"
	StateDiagnosing      State = "DIAGNOSING"
	StateRanked          State = "RANKED"
	StateFallback        State = "FALLBACK"
	StateAbstained       State = "ABSTAINED"
	StatePublished       State = "PUBLISHED"
	StateClosed          State = "CLOSED"
)

var transitions = map[State][]State{
	StateDetected:        {StatePendingSnapshot},
	StatePendingSnapshot: {StateDiagnosing, StateAbstained},
	StateDiagnosing:      {StateRanked, StateFallback, StateAbstained},
	StateRanked:          {StatePublished},
	StateFallback:        {StatePublished},
	StateAbstained:       {StatePublished},
	StatePublished:       {StateDiagnosing, StateClosed},
}

// CanTransition reports whether from -> to is a legal lifecycle edge.
func CanTransition(from, to State) bool {
	for _, s := range transitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// ErrNotFound is returned by stores for missing records.
var ErrNotFound = errors.New("not found")

// Incident is the META record of an incident partition.
type Incident struct {
	Scope       string    `json:"scope"`
	ID          string    `json:"id"`
	State       State     `json:"state"`
	Version     int64     `json:"version"`
	AlertName   string    `json:"alert_name"`
	Fingerprint string    `json:"fingerprint"`
	SLO         string    `json:"slo,omitempty"`
	Summary     string    `json:"summary,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	Rankings    int       `json:"rankings"`
	// LatestJob is the record key of the most recently published job.
	LatestJob string `json:"latest_job,omitempty"`
}

// Summary is the denormalized incidents_by_day projection.
type Summary struct {
	Scope     string    `json:"scope"`
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at"`
	Summary   string    `json:"summary"`
}

// TimelineEvent is an immutable EVENT# row. ID must be deterministic so that
// retries upsert the same row instead of duplicating it.
type TimelineEvent struct {
	ID      string    `json:"id"`
	Time    time.Time `json:"time"`
	Kind    string    `json:"kind"`
	Message string    `json:"message"`
}

// RecordKey is the clustering key: EVENT#<fixed-width UTC time>#<id>.
func (e TimelineEvent) RecordKey() string {
	return "EVENT#" + e.Time.UTC().Format("2006-01-02T15:04:05.000Z") + "#" + e.ID
}

// JobStatus is the diagnosis job status.
type JobStatus string

const (
	JobPending   JobStatus = "PENDING"
	JobRunning   JobStatus = "RUNNING"
	JobCompleted JobStatus = "COMPLETED"
)

// JobKey identifies a job row: (scope, incident_id) partition, record_key row.
type JobKey struct {
	Scope      string `json:"scope"`
	IncidentID string `json:"incident_id"`
	RecordKey  string `json:"record_key"`
}

func (k JobKey) String() string { return k.Scope + "/" + k.IncidentID + "/" + k.RecordKey }

// JobRecordKey derives the stable job key from snapshot and model version.
func JobRecordKey(snapshotID, modelVersion string) string {
	return "JOB#" + snapshotID + "#" + modelVersion
}

// Job is a diagnosis job. Result payload and publication intent live in the
// same row as the fence so that fenced completion is a single conditional write.
type Job struct {
	JobKey
	Status             JobStatus `json:"status"`
	Version            int64     `json:"version"`
	Owner              string    `json:"owner,omitempty"`
	FencingToken       int64     `json:"fencing_token"`
	LeaseUntil         time.Time `json:"lease_until"`
	ClaimID            string    `json:"claim_id,omitempty"`
	Payload            []byte    `json:"payload,omitempty"`
	PublicationPending bool      `json:"publication_pending"`
	SnapshotID         string    `json:"snapshot_id"`
	SnapshotCutoff     time.Time `json:"snapshot_cutoff"`
	ModelVersion       string    `json:"model_version"`
	EnqueuedAt         time.Time `json:"enqueued_at"`
}

// WorkShards is the number of work_by_bucket shards per hour.
const WorkShards = 4

// WorkShard is the deterministic shard of a job's recovery pointer.
func WorkShard(k JobKey) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(k.String()))
	return int(h.Sum32() % WorkShards)
}

// IncidentID derives a stable ID from the alert identity so repeated
// Alertmanager notifications map to one incident.
func IncidentID(scope, alertName, fingerprint string, startsAt time.Time) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%d", scope, alertName, fingerprint, startsAt.UTC().Unix())))
	return "INC-" + hex.EncodeToString(sum[:6])
}

// NewClaimID returns a random RFC 4122 version-4 UUID string.
func NewClaimID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
