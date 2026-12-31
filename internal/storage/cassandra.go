package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"regexp"
	"sort"
	"time"

	"github.com/gocql/gocql"

	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/graph"
	"github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/internal/incident"
	cassandraschema "github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis/schema/cassandra"
)

const (
	eventTTL         = 180 * 24 * time.Hour // incident history retention
	snapshotTTL      = 30 * 24 * time.Hour
	snapshotChunk    = 256 << 10
	maxSnapshotParts = 64
)

// CassandraConfig configures the Cassandra store.
type CassandraConfig struct {
	Hosts             []string
	Keyspace          string
	LocalDC           string
	ReplicationFactor int
	Timeout           time.Duration
	IncidentShards    int // incidents_by_day shards per day
}

// Cassandra is an incident.Store backed by Apache Cassandra. Authoritative
// reads/writes use LOCAL_QUORUM and conditional writes use LOCAL_SERIAL.
type Cassandra struct {
	s      *gocql.Session
	shards int
}

var _ incident.Store = (*Cassandra)(nil)

var identRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,47}$`)

func newCluster(cfg CassandraConfig) *gocql.ClusterConfig {
	c := gocql.NewCluster(cfg.Hosts...)
	c.Consistency = gocql.LocalQuorum
	c.SerialConsistency = gocql.LocalSerial
	c.Timeout = cfg.Timeout
	c.ConnectTimeout = cfg.Timeout
	c.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(cfg.LocalDC))
	return c
}

// Migrate creates the keyspace (NetworkTopologyStrategy, cfg.LocalDC with
// cfg.ReplicationFactor) and tables if they do not exist.
func Migrate(cfg CassandraConfig) error {
	if !identRe.MatchString(cfg.Keyspace) || !identRe.MatchString(cfg.LocalDC) {
		return fmt.Errorf("invalid keyspace or datacenter name")
	}
	sys, err := newCluster(cfg).CreateSession()
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer sys.Close()
	ks := fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', '%s': %d}",
		cfg.Keyspace, cfg.LocalDC, max(1, cfg.ReplicationFactor))
	if err := sys.Query(ks).Exec(); err != nil {
		return fmt.Errorf("create keyspace: %w", err)
	}
	c := newCluster(cfg)
	c.Keyspace = cfg.Keyspace
	s, err := c.CreateSession()
	if err != nil {
		return err
	}
	defer s.Close()
	for _, stmt := range cassandraschema.Statements() {
		if err := s.Query(stmt).Exec(); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
	}
	return nil
}

// NewCassandra connects to the keyspace.
func NewCassandra(cfg CassandraConfig) (*Cassandra, error) {
	c := newCluster(cfg)
	c.Keyspace = cfg.Keyspace
	s, err := c.CreateSession()
	if err != nil {
		return nil, fmt.Errorf("connect to cassandra: %w", err)
	}
	return &Cassandra{s: s, shards: max(1, cfg.IncidentShards)}, nil
}

// Close releases the session.
func (c *Cassandra) Close() { c.s.Close() }

// Ping checks connectivity.
func (c *Cassandra) Ping(ctx context.Context) error {
	return c.s.Query("SELECT release_version FROM system.local").WithContext(ctx).Exec()
}

func cas(q *gocql.Query) (bool, error) {
	return q.MapScanCAS(map[string]interface{}{})
}

func (c *Cassandra) serial(ctx context.Context, stmt string, args ...interface{}) *gocql.Query {
	return c.s.Query(stmt, args...).WithContext(ctx).Consistency(gocql.Consistency(gocql.LocalSerial)) // serial read of LWT-managed rows
}

func (c *Cassandra) incidentShard(id string) int16 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int16(h.Sum32() % uint32(c.shards))
}

func (c *Cassandra) CreateIncident(ctx context.Context, inc incident.Incident) (bool, error) {
	payload, err := json.Marshal(inc)
	if err != nil {
		return false, err
	}
	applied, err := cas(c.s.Query(`INSERT INTO incident_records (scope, incident_id, record_key, status, version, payload)
		VALUES (?, ?, 'META', ?, ?, ?) IF NOT EXISTS`, inc.Scope, inc.ID, string(inc.State), inc.Version, payload).WithContext(ctx))
	if err != nil {
		return false, err
	}
	// Denormalized list projection; idempotent upsert, repaired on replay.
	day := inc.CreatedAt.UTC().Truncate(24 * time.Hour)
	err = c.s.Query(`INSERT INTO incidents_by_day (scope, day, shard, created_at, incident_id, summary)
		VALUES (?, ?, ?, ?, ?, ?) USING TTL ?`, inc.Scope, day, c.incidentShard(inc.ID), inc.CreatedAt.UTC(),
		inc.ID, inc.Summary, int(eventTTL.Seconds())).WithContext(ctx).Exec()
	return applied, err
}

func (c *Cassandra) GetIncident(ctx context.Context, scope, id string) (incident.Incident, error) {
	var status string
	var version int64
	var payload []byte
	err := c.serial(ctx, `SELECT status, version, payload FROM incident_records
		WHERE scope = ? AND incident_id = ? AND record_key = 'META'`, scope, id).Scan(&status, &version, &payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return incident.Incident{}, incident.ErrNotFound
	}
	if err != nil {
		return incident.Incident{}, err
	}
	var inc incident.Incident
	if err := json.Unmarshal(payload, &inc); err != nil {
		return incident.Incident{}, fmt.Errorf("decode incident: %w", err)
	}
	inc.State, inc.Version = incident.State(status), version // columns are authoritative
	return inc, nil
}

func (c *Cassandra) UpdateIncident(ctx context.Context, inc incident.Incident, expected int64) (bool, error) {
	inc.Version = expected + 1
	payload, err := json.Marshal(inc)
	if err != nil {
		return false, err
	}
	return cas(c.s.Query(`UPDATE incident_records SET status = ?, version = ?, payload = ?
		WHERE scope = ? AND incident_id = ? AND record_key = 'META' IF version = ?`,
		string(inc.State), inc.Version, payload, inc.Scope, inc.ID, expected).WithContext(ctx))
}

func (c *Cassandra) ListIncidents(ctx context.Context, scope string, day time.Time, limit int) ([]incident.Summary, error) {
	d := day.UTC().Truncate(24 * time.Hour)
	var out []incident.Summary
	for shard := 0; shard < c.shards; shard++ {
		iter := c.s.Query(`SELECT created_at, incident_id, summary FROM incidents_by_day
			WHERE scope = ? AND day = ? AND shard = ? LIMIT ?`, scope, d, int16(shard), limit).WithContext(ctx).Iter()
		var s incident.Summary
		for iter.Scan(&s.CreatedAt, &s.ID, &s.Summary) {
			s.Scope = scope
			out = append(out, s)
		}
		if err := iter.Close(); err != nil {
			return nil, err
		}
	}
	sortSummaries(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (c *Cassandra) AppendEvent(ctx context.Context, scope, id string, ev incident.TimelineEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return c.s.Query(`INSERT INTO incident_records (scope, incident_id, record_key, status, payload)
		VALUES (?, ?, ?, ?, ?) USING TTL ?`, scope, id, ev.RecordKey(), ev.Kind, payload,
		int(eventTTL.Seconds())).WithContext(ctx).Exec()
}

func (c *Cassandra) Timeline(ctx context.Context, scope, id string, limit int) ([]incident.TimelineEvent, error) {
	iter := c.s.Query(`SELECT payload FROM incident_records
		WHERE scope = ? AND incident_id = ? AND record_key >= 'EVENT#' AND record_key < 'EVENT$' LIMIT ?`,
		scope, id, limit).WithContext(ctx).Iter()
	var out []incident.TimelineEvent
	var payload []byte
	for iter.Scan(&payload) {
		var ev incident.TimelineEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			_ = iter.Close()
			return nil, fmt.Errorf("decode event: %w", err)
		}
		out = append(out, ev)
	}
	return out, iter.Close()
}

// jobSpec is the immutable part of a job row.
type jobSpec struct {
	SnapshotID     string    `json:"snapshot_id"`
	SnapshotCutoff time.Time `json:"snapshot_cutoff"`
	ModelVersion   string    `json:"model_version"`
	EnqueuedAt     time.Time `json:"enqueued_at"`
}

func (c *Cassandra) CreateJob(ctx context.Context, job incident.Job) (bool, error) {
	spec, err := json.Marshal(jobSpec{job.SnapshotID, job.SnapshotCutoff, job.ModelVersion, job.EnqueuedAt})
	if err != nil {
		return false, err
	}
	created, err := cas(c.s.Query(`INSERT INTO incident_records
		(scope, incident_id, record_key, status, version, fencing_token, publication_pending, spec)
		VALUES (?, ?, ?, ?, ?, ?, false, ?) IF NOT EXISTS`,
		job.Scope, job.IncidentID, job.RecordKey, string(job.Status), job.Version, job.FencingToken, spec).WithContext(ctx))
	if err != nil {
		return false, err
	}
	// Recovery pointer in a different partition: eventual projection
	// consistency, repaired by redelivery and the sweeper. Never TTL'd.
	w := workPointer(job)
	err = c.s.Query(`INSERT INTO work_by_bucket (work_hour, shard, enqueued_at, job_id, scope, incident_id, record_key)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, w.hour, int16(w.shard), w.enqueued, job.JobKey.String(),
		job.Scope, job.IncidentID, job.RecordKey).WithContext(ctx).Exec()
	return created, err
}

func (c *Cassandra) GetJob(ctx context.Context, key incident.JobKey) (incident.Job, error) {
	j := incident.Job{JobKey: key}
	var status string
	var owner *string
	var lease *time.Time
	var claim gocql.UUID
	var spec []byte
	var pending *bool
	err := c.serial(ctx, `SELECT status, version, owner, fencing_token, lease_until, claim_id, payload, publication_pending, spec
		FROM incident_records WHERE scope = ? AND incident_id = ? AND record_key = ?`,
		key.Scope, key.IncidentID, key.RecordKey).
		Scan(&status, &j.Version, &owner, &j.FencingToken, &lease, &claim, &j.Payload, &pending, &spec)
	if errors.Is(err, gocql.ErrNotFound) {
		return j, incident.ErrNotFound
	}
	if err != nil {
		return j, err
	}
	j.Status = incident.JobStatus(status)
	if owner != nil {
		j.Owner = *owner
	}
	if lease != nil {
		j.LeaseUntil = *lease
	}
	if claim != (gocql.UUID{}) {
		j.ClaimID = claim.String()
	}
	if pending != nil {
		j.PublicationPending = *pending
	}
	var sp jobSpec
	if err := json.Unmarshal(spec, &sp); err != nil {
		return j, fmt.Errorf("decode job spec: %w", err)
	}
	j.SnapshotID, j.SnapshotCutoff, j.ModelVersion, j.EnqueuedAt = sp.SnapshotID, sp.SnapshotCutoff, sp.ModelVersion, sp.EnqueuedAt
	return j, nil
}

func (c *Cassandra) ClaimJob(ctx context.Context, obs incident.Job, owner, claimID string, now, leaseUntil time.Time) (bool, error) {
	uuid, err := gocql.ParseUUID(claimID)
	if err != nil {
		return false, err
	}
	const set = `UPDATE incident_records SET status = 'RUNNING', owner = ?, claim_id = ?, lease_until = ?,
		fencing_token = ?, version = ? WHERE scope = ? AND incident_id = ? AND record_key = ? `
	args := []interface{}{owner, uuid, leaseUntil, obs.FencingToken + 1, obs.Version + 1,
		obs.Scope, obs.IncidentID, obs.RecordKey, obs.Version}
	switch obs.Status {
	case incident.JobPending:
		return cas(c.s.Query(set+`IF version = ? AND status = 'PENDING'`, args...).WithContext(ctx))
	case incident.JobRunning:
		args = append(args, now)
		return cas(c.s.Query(set+`IF version = ? AND status = 'RUNNING' AND lease_until < ?`, args...).WithContext(ctx))
	default:
		return false, nil
	}
}

func (c *Cassandra) CompleteJob(ctx context.Context, key incident.JobKey, fence, version int64, payload []byte) (bool, error) {
	return cas(c.s.Query(`UPDATE incident_records SET status = 'COMPLETED', payload = ?, publication_pending = true, version = ?
		WHERE scope = ? AND incident_id = ? AND record_key = ?
		IF fencing_token = ? AND status = 'RUNNING' AND version = ?`,
		payload, version+1, key.Scope, key.IncidentID, key.RecordKey, fence, version).WithContext(ctx))
}

func (c *Cassandra) MarkPublished(ctx context.Context, key incident.JobKey, version int64) (bool, error) {
	return cas(c.s.Query(`UPDATE incident_records SET publication_pending = false, version = ?
		WHERE scope = ? AND incident_id = ? AND record_key = ?
		IF version = ? AND publication_pending = true`,
		version+1, key.Scope, key.IncidentID, key.RecordKey, version).WithContext(ctx))
}

func (c *Cassandra) PendingWork(ctx context.Context, hour time.Time, limit int) ([]incident.JobKey, error) {
	h := hour.UTC().Truncate(time.Hour)
	type row struct {
		at  time.Time
		key incident.JobKey
	}
	var rows []row
	for shard := 0; shard < incident.WorkShards; shard++ {
		iter := c.s.Query(`SELECT enqueued_at, scope, incident_id, record_key FROM work_by_bucket
			WHERE work_hour = ? AND shard = ? LIMIT ?`, h, int16(shard), limit).WithContext(ctx).Iter()
		var r row
		for iter.Scan(&r.at, &r.key.Scope, &r.key.IncidentID, &r.key.RecordKey) {
			rows = append(rows, r)
		}
		if err := iter.Close(); err != nil {
			return nil, err
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].at.Before(rows[j].at) })
	out := make([]incident.JobKey, 0, len(rows))
	for _, r := range rows {
		if limit > 0 && len(out) == limit {
			break
		}
		out = append(out, r.key)
	}
	return out, nil
}

func (c *Cassandra) DeleteWork(ctx context.Context, job incident.Job) error {
	w := workPointer(job)
	return c.s.Query(`DELETE FROM work_by_bucket WHERE work_hour = ? AND shard = ? AND enqueued_at = ? AND job_id = ?`,
		w.hour, int16(w.shard), w.enqueued, job.JobKey.String()).WithContext(ctx).Exec()
}

type manifest struct {
	SchemaVersion int    `json:"schema_version"`
	Chunks        int    `json:"chunks"`
	Size          int    `json:"size"`
	SHA256        string `json:"sha256"`
}

// PutSnapshot writes immutable chunks first and the manifest last, so a
// manifest is visible only once every chunk was acknowledged.
func (c *Cassandra) PutSnapshot(ctx context.Context, s *graph.Snapshot) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	n := (len(data) + snapshotChunk - 1) / snapshotChunk
	if n > maxSnapshotParts {
		return fmt.Errorf("snapshot %s too large: %d bytes", s.ID, len(data))
	}
	ttl := int(snapshotTTL.Seconds())
	for i := 0; i < n; i++ {
		part := data[i*snapshotChunk : min(len(data), (i+1)*snapshotChunk)]
		if err := c.s.Query(`INSERT INTO snapshot_chunks (scope, snapshot_id, chunk_no, payload) VALUES (?, ?, ?, ?) USING TTL ?`,
			s.Scope, s.ID, i, part, ttl).WithContext(ctx).Exec(); err != nil {
			return fmt.Errorf("write chunk %d: %w", i, err)
		}
	}
	sum := sha256.Sum256(data)
	m, _ := json.Marshal(manifest{SchemaVersion: s.SchemaVersion, Chunks: n, Size: len(data), SHA256: hex.EncodeToString(sum[:])})
	return c.s.Query(`INSERT INTO snapshots_by_bucket (scope, bucket_hour, cutoff, snapshot_id, manifest) VALUES (?, ?, ?, ?, ?) USING TTL ?`,
		s.Scope, s.Cutoff.UTC().Truncate(time.Hour), s.Cutoff.UTC(), s.ID, m, ttl).WithContext(ctx).Exec()
}

// GetSnapshot reads the manifest, then verifies chunk count and checksum.
func (c *Cassandra) GetSnapshot(ctx context.Context, scope, id string, cutoff time.Time) (*graph.Snapshot, error) {
	var mb []byte
	err := c.s.Query(`SELECT manifest FROM snapshots_by_bucket WHERE scope = ? AND bucket_hour = ? AND cutoff = ? AND snapshot_id = ?`,
		scope, cutoff.UTC().Truncate(time.Hour), cutoff.UTC(), id).WithContext(ctx).Scan(&mb)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, incident.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(mb, &m); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	iter := c.s.Query(`SELECT chunk_no, payload FROM snapshot_chunks WHERE scope = ? AND snapshot_id = ?`, scope, id).
		WithContext(ctx).Iter()
	data := make([]byte, 0, m.Size)
	var no, want int
	var part []byte
	for iter.Scan(&no, &part) {
		if no != want {
			_ = iter.Close()
			return nil, fmt.Errorf("snapshot %s: missing chunk %d", id, want)
		}
		data = append(data, part...)
		want++
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if want != m.Chunks || hex.EncodeToString(sum[:]) != m.SHA256 {
		return nil, fmt.Errorf("snapshot %s failed verification", id)
	}
	var s graph.Snapshot
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, err
	}
	return &s, nil
}
