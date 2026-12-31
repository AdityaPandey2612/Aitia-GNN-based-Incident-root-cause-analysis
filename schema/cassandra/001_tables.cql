-- Sentinel Cassandra tables (query-first model, see docs/design/sentinel-design-v2.md §3).
-- Apply inside the keyspace, e.g.:  cqlsh -k sentinel -f schema/cassandra/001_tables.cql
-- The keyspace itself is created by `sentinel -cassandra-migrate` (or 000_keyspace.cql)
-- because its replication factor/datacenter differ between local RF3 and the RF1 demo.
--
-- Deviation from the design draft: incident_records gains an immutable `spec`
-- blob holding the job spec (snapshot cutoff, model version, enqueue time).

CREATE TABLE IF NOT EXISTS incident_records (
    scope text, incident_id text, record_key text,
    status text, version bigint,
    owner text, fencing_token bigint,
    lease_until timestamp, claim_id uuid,
    payload blob, publication_pending boolean,
    spec blob,
    PRIMARY KEY ((scope, incident_id), record_key)
);

CREATE TABLE IF NOT EXISTS telemetry_by_bucket (
    scope text, service_id text, bucket_hour timestamp,
    shard smallint, event_time timestamp, event_id text,
    payload blob,
    PRIMARY KEY ((scope, service_id, bucket_hour, shard), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND default_time_to_live = 86400
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'HOURS', 'compaction_window_size': 1};

CREATE TABLE IF NOT EXISTS snapshots_by_bucket (
    scope text, bucket_hour timestamp,
    cutoff timestamp, snapshot_id text,
    manifest blob,
    PRIMARY KEY ((scope, bucket_hour), cutoff, snapshot_id)
) WITH CLUSTERING ORDER BY (cutoff DESC, snapshot_id ASC);

CREATE TABLE IF NOT EXISTS snapshot_chunks (
    scope text, snapshot_id text, chunk_no int, payload blob,
    PRIMARY KEY ((scope, snapshot_id), chunk_no)
);

CREATE TABLE IF NOT EXISTS incidents_by_day (
    scope text, day date, shard smallint, created_at timestamp,
    incident_id text, summary text,
    PRIMARY KEY ((scope, day, shard), created_at, incident_id)
) WITH CLUSTERING ORDER BY (created_at DESC, incident_id ASC);

CREATE TABLE IF NOT EXISTS work_by_bucket (
    work_hour timestamp, shard smallint, enqueued_at timestamp,
    job_id text, scope text, incident_id text, record_key text,
    PRIMARY KEY ((work_hour, shard), enqueued_at, job_id)
);

CREATE TABLE IF NOT EXISTS checkpoints (
    scope text, stream_partition text,
    version bigint, committed_offset bigint, state blob,
    PRIMARY KEY ((scope, stream_partition))
);
