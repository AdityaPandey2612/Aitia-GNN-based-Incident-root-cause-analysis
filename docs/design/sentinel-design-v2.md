# Sentinel — Distributed Incident Diagnosis
**Design v2.0 | Go · Apache Cassandra · Kubernetes · Temporal GNN**  
**Status:** Proposed; implementation and benchmarks pending.

## 1. Objective

Sentinel is a Google SRE-inspired incident diagnosis platform for distributed systems. It detects user-facing SLO degradation, reconstructs the service dependency graph, and ranks probable incident origins using a temporal graph neural network. It remains useful during overload, missing telemetry, database degradation and model failure.

The main engineering contributions are:

- Reliable Go event processing and crash-recoverable incident coordination.
- Access-pattern-driven Cassandra storage using partition and clustering (sort) keys.
- Tunable consistency, replication, conditional writes, fencing and bounded retention.
- SLO-based detection, graceful degradation, and reproducible fault and capacity tests.
- Graph-based probabilistic diagnosis that reduces manual investigation.
- A public demo targeting zero recurring hosting cost.

**Non-goals:** autonomous production remediation, guaranteed causal proof, arbitrary multi-root diagnosis, or node-level HA on a single free VM. This project follows public SRE principles, not Google's proprietary stack or hiring criteria.

## 2. Architecture and stack

```mermaid
flowchart TD
    APP[Instrumented Kubernetes services] --> PROM[Prometheus]
    APP --> OTEL[OpenTelemetry Collector]
    PROM --> ALERT[Prometheus SLO rules / Alertmanager]
    PROM --> IN[Go telemetry ingestion]
    OTEL --> IN
    IN --> NATS[NATS JetStream]
    NATS --> GRAPH[Go graph and window engine]
    GRAPH --> DB[(Apache Cassandra)]
    ALERT --> COORD[Go incident reconciler]
    DB --> COORD
    COORD --> ML[Python gRPC temporal GNN]
    COORD --> FALL[Deterministic fallback]
    ML --> COORD
    FALL --> COORD
    COORD --> DB
    DB --> API[Read-only Go API]
    API --> WEB[Public dashboard]
```

| Layer | Technology |
|---|---|
| Core services | Go, bounded worker pools, contexts, gRPC, Protobuf |
| Storage | Apache Cassandra, CQL, Go gocql driver |
| Event transport | NATS JetStream, at-least-once delivery |
| Observability | Prometheus, Alertmanager, OpenTelemetry |
| Orchestration | K3s/Kubernetes, optional controller-runtime CRDs |
| ML | PyTorch, PyTorch Geometric, Python gRPC CPU serving |
| Delivery | Terraform, Helm, GitHub Actions |
| Testing | Go test/race/fuzz/pprof, k6, Chaos Mesh |
| UI / hosting | Static Next.js or Vite, OCI Always Free, Cloudflare Pages |

Start with a modular Go service and a separate model service. Do not split modules into independent deployments unless failure isolation or profiling justifies it. Prometheus and Alertmanager must continue operating independently of Cassandra, the GNN and the dashboard; a shared-node outage can still affect everything.

Cassandra replaces PostgreSQL as the authoritative application datastore. Prometheus remains the time-series monitoring system; JetStream retains bounded in-flight events; Parquet stores offline training datasets.

## 3. Cassandra: query-first data model

Cassandra hashes the partition key to locate a replica set and orders rows within each partition using **clustering columns**, its equivalent of DynamoDB's sort key. Use separate tables for materially different queries rather than joins, unrestricted scans or ALLOW FILTERING.

### 3.1 Access patterns

| Query | Table | Partition key (PK) | Clustering / sort key (SK) |
|---|---|---|---|
| Read incident timeline, metadata or diagnosis job | incident_records | (scope, incident_id) | record_key |
| List recent incidents | incidents_by_day | (scope, UTC day, shard) | created_at, incident_id |
| Read service telemetry time range | telemetry_by_bucket | (scope, service_id, UTC hour, shard) | event_time, event_id |
| Retrieve latest graph manifest or replay interval | snapshots_by_bucket | (scope, UTC hour) | cutoff, snapshot_id |
| Read graph payload chunks | snapshot_chunks | (scope, snapshot_id) | chunk_no |
| Recover pending jobs / publication | work_by_bucket | (work_hour, shard) | enqueued_at, job_id |
| Restore streaming state | checkpoints | (scope, stream_partition) | none (single row) |

Scope is a stable tenant/cluster identity. Time buckets are UTC; enforce max page sizes, bounded fan-out and stable chronological ordering. Explicitly query current and preceding buckets for ranges crossing boundaries. The time/shard values used on first delivery are deterministic or carried in the original event, never recomputed from retry time.

### 3.2 CQL schema

Example keyspace: one local datacenter named dc1, replication factor 3 (local experiments); configure the actual datacenter name. Use RF=1 for the single-node public demo.

```sql
CREATE KEYSPACE sentinel
WITH replication = {
  'class': 'NetworkTopologyStrategy', 'dc1': 3
};

CREATE TABLE sentinel.incident_records (
    scope text, incident_id text, record_key text,
    status text, version bigint,
    owner text, fencing_token bigint,
    lease_until timestamp, claim_id uuid,
    payload blob, publication_pending boolean,
    PRIMARY KEY ((scope, incident_id), record_key)
);

CREATE TABLE sentinel.telemetry_by_bucket (
    scope text, service_id text, bucket_hour timestamp,
    shard smallint, event_time timestamp, event_id text,
    payload blob,
    PRIMARY KEY ((scope, service_id, bucket_hour, shard),
                 event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND default_time_to_live = 86400
  AND compaction = {'class': 'TimeWindowCompactionStrategy'};

CREATE TABLE sentinel.snapshots_by_bucket (
    scope text, bucket_hour timestamp,
    cutoff timestamp, snapshot_id text,
    manifest blob,
    PRIMARY KEY ((scope, bucket_hour), cutoff, snapshot_id)
) WITH CLUSTERING ORDER BY (cutoff DESC, snapshot_id ASC);

CREATE TABLE sentinel.snapshot_chunks (
    scope text, snapshot_id text, chunk_no int, payload blob,
    PRIMARY KEY ((scope, snapshot_id), chunk_no)
);

CREATE TABLE sentinel.incidents_by_day (
    scope text, day date, shard smallint, created_at timestamp,
    incident_id text, summary text,
    PRIMARY KEY ((scope, day, shard), created_at, incident_id)
) WITH CLUSTERING ORDER BY (created_at DESC, incident_id ASC);

CREATE TABLE sentinel.work_by_bucket (
    work_hour timestamp, shard smallint, enqueued_at timestamp,
    job_id text, scope text, incident_id text, record_key text,
    PRIMARY KEY ((work_hour, shard), enqueued_at, job_id)
);

CREATE TABLE sentinel.checkpoints (
    scope text, stream_partition text,
    version bigint, committed_offset bigint, state blob,
    PRIMARY KEY ((scope, stream_partition))
);
```

Schema is illustrative; migration tooling, TTLs, size/validation limits and selected Cassandra version must be tested. Store typed serialized payloads with schema version and checksum, not unbounded JSON/blob records. Enforce maximum snapshot/chunk counts. A snapshot manifest becomes visible only after all immutable chunks are acknowledged at the selected consistency level; readers verify all chunks and checksum before use. Orphan chunks are recoverable/expirable.

Incident partition example:

| PK | SK | Value |
|---|---|---|
| (shop, INC-001) | META | Incident status, SLO, owner |
| (shop, INC-001) | EVENT#2026-12-31T12:00:01.000Z#abc | Alert fired |
| (shop, INC-001) | JOB#snap-42#model-v1 | Lease, fence, terminal ranking and publication intent |
| (shop, INC-001) | EVENT#2026-12-31T12:00:06.000Z#def | Diagnosis published |
| (shop, INC-001) | POSTMORTEM | Evidence and follow-up |

Use fixed-width UTC timestamps in text keys and stable IDs for ties; encode delimiters safely. Service telemetry uses native timestamp clustering columns instead of string ordering.

```sql
-- Incident events only (lexical prefix interval)
SELECT record_key, payload
FROM sentinel.incident_records
WHERE scope = 'shop' AND incident_id = 'INC-001'
  AND record_key >= 'EVENT#' AND record_key < 'EVENT$';

-- Latest observations for a service in one hour/shard
SELECT event_time, event_id, payload
FROM sentinel.telemetry_by_bucket
WHERE scope = ? AND service_id = ? AND bucket_hour = ?
  AND shard = ? AND event_time >= ? AND event_time < ?
LIMIT 1000;
```

Query all relevant buckets/shards concurrently with a bounded pool; merge sorted streams with a heap, not a global scan. The incident list is a denormalized projection, not the authority for job state. Repair it from durable work records on replay.

### 3.3 Hot partitions, consistency and storage

For service telemetry, choose shard = stableHash(eventID) mod S. Time bucketing limits partition growth; sharding spreads a hot service's load across replica sets probabilistically. A higher S adds query fan-out, merge latency and metadata. Start at S=1 for low-rate demo and compare 1/4/8/16 for a synthetic hot service. Bound incident history and re-ranking frequency; exceptionally long incidents should move older events to bucketed history.

For a three-replica cluster:

- Noncritical telemetry: optionally LOCAL_ONE for lower latency, explicitly accepting possible stale reads or loss of the latest acknowledged data if that replica fails before propagation. Re-read/repair as needed; use LOCAL_QUORUM for checkpoints, graph manifests and authoritative inputs.
- Incident and job reads/writes: LOCAL_QUORUM, with LOCAL_SERIAL for conditional writes within the single datacenter. RF=3 means two acknowledgments for quorum; one replica can be unavailable if the remaining replicas are healthy.
- Public RF=1: quorum equals one; no replica failure tolerance.

Quorum overlap (R+W>N) is not serializability. Use lightweight transactions (LWT/Paxos) for compare-and-set/Fencing, not every telemetry insert. Keep LWT ownership updates separate from ordinary mutable writes to that same authoritative row.

Retention: 24 h raw normalized telemetry at demo volume; 7 d aggregate data if capacity permits; 30 d selected snapshot manifests/payloads; 180 d incident history or explicit archive. Enforce TTL from original expiration time on retries (skip expired events), not a new lifetime. Critical pending work must not expire until terminal publication and recovery are verified. Use TWCS for immutable expiring time series and benchmark compaction strategy for other workloads. TTL expiry creates tombstones; physical reclamation depends on compaction and repair. Keep backup and repair policies consistent with gc_grace_seconds.

## 4. Go data plane and reliability

### Event flow

1. Receive normalized OpenTelemetry spans and metric batches with stable ID, service identity, event time and schema version.
2. Publish to JetStream with bounded buffers; count rejected, duplicate and late events.
3. Partition by stable service identity; fixed workers own rolling aggregation state. Use 5 s buckets, 10 s lateness, a 5 min ring buffer (60 observations), event-time watermarks, and immutable snapshots.
4. Update the directed caller→callee graph from reliable trace relations; record edge provenance and freshness (initial TTL 15 min). Missing data is masked, not fabricated.
5. Persist deterministic telemetry records and durable offset/aggregate/dedup checkpoints before acknowledging broker deliveries. A restart restores state and replays unacknowledged items.

Within each processing partition, advance a contiguous ordered checkpoint only after all preceding updates are safely durable; store offset and aggregate/dedup state together in a versioned conditional checkpoint update. Broker offsets must not be interpreted as unique application event IDs. Bound deduplication history to replay retention: stable event-key upserts avoid duplicate rows but in-memory aggregates also must deduplicate. Freeze a checkpoint before serialization; cap its size. If broker retention or dedup horizon is exceeded, report a gap and rebuild where possible rather than silently promise exactly-once.

### Incident lifecycle

```mermaid
stateDiagram-v2
    [*] --> Detected
    Detected --> PendingSnapshot
    PendingSnapshot --> Diagnosing
    Diagnosing --> Ranked
    Diagnosing --> Fallback
    Diagnosing --> Abstained
    PendingSnapshot --> Abstained
    Ranked --> Published
    Fallback --> Published
    Abstained --> Published
    Published --> Diagnosing: next eligible snapshot
    Published --> Closed: SLO recovered
```

Alertmanager sends repeatable triggers. Ingest triggers via durable messaging, derive a stable incident/job key from incident, immutable snapshot and requested model version, and create the job using INSERT IF NOT EXISTS. Bound repeat rankings. Cassandra is the sole authority for job ownership.

### Conditional job ownership and publication

Worker reads owner/version/lease, then claims an available or expired job by conditional update comparing the observed version and lifecycle; increment the fencing token atomically. Use a unique claim ID and conservative clock-skew/lease assumptions. After an ambiguous LWT timeout, re-read serially and reconcile the same claim ID instead of claiming unconditional success.

The result and durable publication intent live in the **same job row** as the fence, allowing atomic fenced completion:

```sql
UPDATE sentinel.incident_records
SET status = 'COMPLETED', payload = ?,
    publication_pending = true, version = ?
WHERE scope = ? AND incident_id = ? AND record_key = ?
IF fencing_token = ? AND status = 'RUNNING' AND version = ?;
```

Verify the applied flag. If a replacement worker advances the token, the stale worker cannot complete. Only the publisher reads committed pending results. Its deterministic event ID lets it retry timeline/index/outbox projections and downstream notification without duplicating logical records. Clear publication_pending with CAS after required durable writes/acknowledgments; a crash before this can cause repeat delivery, so consumers deduplicate. Do not claim exactly-once external side effects.

**Cross-partition recovery:** Cassandra is not a relational transaction engine. Before acknowledging the durable alert/job command, write both the canonical job row and a deterministic work_by_bucket pointer. If either write fails or completion is ambiguous, retry idempotently; a crash between writes is repaired by broker redelivery. A bounded sweeper reads known retained work-hour/shard ranges, checks canonical jobs, repairs missing projections and retries unfinished work. Never expire pointers to pending jobs; track sweeper cursor and backlog, retain unresolved pointers and monitor repair gaps. Bucket scans are paged and bounded per cycle, and old unresolved work remains discoverable. This is intentionally eventual projection consistency, not a multi-partition atomic commit. Avoid relying on materialized views or logged batches for cross-partition coordination.

### Overload controls

Separate critical alert/incident work from bulk ingestion and experiment workers. Limit queues, graph sizes, per-scope rate, query fan-out and retries. Propagate deadlines to CQL and gRPC (initial ML budget 500 ms). Use jittered backoff and circuit breakers; never retry permanent validation errors. During model failure, return heuristic ranking or unknown. During Cassandra failure, independent SLO paging continues; report pending/unavailable diagnosis and recover using durable input if retained. No false successful publication.

## 5. SLO-based reliability

Four golden signals: latency, traffic, errors and saturation. Use black-box checkout probes plus white-box application and Sentinel telemetry. Page on user outcomes, not merely an abnormal model score.

| SLO (proposed) | Good / eligible events | Window |
|---|---|---|
| Checkout availability 99.9% | Successful / valid requests including timeouts | 30 d |
| Checkout latency 99% | Successful within 500 ms / valid requests | 30 d |
| Sentinel terminal status 99% | Valid persisted result/status within 5 s / unique eligible alerts | 7 d |
| Snapshot freshness 99% | Fresh snapshot / scheduled opportunities, including missed ones | 7 d |

Let error budget b=1-S and burn rate B=bad-request ratio/b. A 1% bad rate against a 99.9% SLO gives B=10.

For a 30-day availability SLO, use multi-window burn thresholds as starting points: page when both 1h/5m >14.4 or both 6h/30m >6; ticket when both 3d/6h >1. Unit-test rules via promtool, handle no data/low traffic explicitly, and label compressed demo windows. A fallback/abstention can satisfy terminal-status availability but not model accuracy. Track accepted diagnosis coverage separately.

Stop nonessential releases when budgets are exhausted or unknown. Canary new backend/model versions against baseline on latency/error/coverage metrics; pause or roll back on regression. Evaluate new model accuracy offline on labels, then shadow/canary. Do not force multiple replicas on the free VM if capacity is inadequate.

## 6. Temporal GNN diagnosis

For directed graph G=(V,E), X has shape [N,60,24] and a matching observation mask. Node features: CPU/memory, request rates, latency percentiles, errors/timeouts, restarts/readiness, network, queue/pool/disk saturation, log error rate, SLO burn and anomaly scores. Edge attributes: calls/s, P50/P95/P99 latency, errors, timeouts, observation count and age; masks included. Standardize with train-only or past-healthy baselines.

```mermaid
flowchart LR
    X["N×60×48 values + masks"] --> GRU["Shared GRU 64"]
    GRU --> PROJ["Projection 128"]
    PROJ --> GNN["2 directed edge-aware GAT layers"]
    E["E×16 edge features + masks"] --> GNN
    GNN --> HEAD["MLP 128→64→1"]
    HEAD --> RANK["Calibrated rank"]
```

Shared GRU avoids memorizing service IDs. Separate message weights for caller/callee neighborhoods; each layer uses edge-aware attention and residual normalization. For relation r and neighbor j:

$$
s_{ij}^{r}=a_r^T\operatorname{LeakyReLU}(W_rh_i+U_rh_j+B_re_{ij}),\quad
m_i^r=\sum_{j\in N_r(i)}\operatorname{softmax}_j(s_{ij}^r)(V_rh_j+C_re_{ij})
$$

Score each eligible node with an MLP; normalize per graph, not across the batch:

$$
p_i=\operatorname{softmax}_i(\text{score}_i),\qquad L_{root}=-\log p_{true}.
$$

Optional margin ranking loss and masked auxiliary symptom prediction are ablations, not required complexity. Calibrate with a held-out temperature; report NLL, Brier score and risk–coverage. Accept only if schema, snapshot freshness, coverage and confidence are sufficient. Low confidence or out-of-scope edge/multi-root faults may abstain. Model attention/probability is not causal evidence.

Go calls a private gRPC RankRootCauses RPC with snapshot ID, cutoff, ordered node/edge arrays, masks and schema/model versions. Python validates shape, finite values and size limits and returns sorted candidates, scores/probabilities and status. Deadline/overload/failure activates deterministic fallback based on anomaly onset, local saturation and affected caller paths. Heuristic scores are not calibrated probabilities. Publish observed telemetry, provenance and timestamps; no invented explanation.

## 7. Experiments, capacity and engineering evidence

Build a 5–8 service Kubernetes testbed, load generator and isolated Go chaos orchestrator. Run warmup, baseline, verified fault, observe, cleanup and recovery. Start with CPU, memory, pod failure and connection-pool faults; test network-edge and simultaneous failures as out-of-scope. Store seeds, topology, image digest, severity, trigger timestamps and labels separately. Never include injection metadata in model input. Start with a small smoke dataset, then 100–200 varied experiments as resources permit. Split whole incidents into train/validation/calibration/test, with held-out service/topology tests.

### Benchmark matrix

| Engineering problem | Experiment / evidence |
|---|---|
| Hot partition | 1/4/8/16 shards; p99 writes, read fan-out, per-node load |
| Replication | RF3 local cluster; LOCAL_ONE vs LOCAL_QUORUM; lose one/two nodes |
| OCC and fencing | Concurrent LWT conflicts; old owner denied after replacement; ambiguous timeout recovery |
| Idempotency | Duplicate/reordered deliveries and crash-before-ack; equivalent closed graph |
| TTL / compaction | Expiry, tombstones, SSTables, disk/CPU and read/write amplification |
| Broker/Cassandra/model outage | Bounded backlog, honest degraded status, durable recoverability when assumptions hold |
| Overload | Offered/admitted goodput, p99, drops, queue depth, RSS; keep SLO paging independent |
| ML quality | Max anomaly, heuristic, PageRank, GRU, GNN/TD-GAT; top-1/top-3, MRR, calibration and latency |

Run on documented hardware and repeat with paired workloads. Publish actual outcomes and limitations. Local three-node containers demonstrate replica process failure, not independent-machine HA. Use Linux cgroup metrics, ss, DNS/connection timing, pprof and execution trace to investigate at least one network/resource bottleneck, publish before/after measurements and a blameless postmortem.

### NALSD-style capacity budget

- 10k events/s × 250 B = 2.5 MB/s or **216 GB/day** before indexes, compaction and replicas; not viable for indefinite raw retention on a free VM. At 100 events/s, ~2.16 GB/day. Use aggregate features, bounded JetStream storage and selected replay snapshots.
- Hot service 1k events/s × 250 B × 3600 s / 4 shards gives ~225 MB/shard/hour raw payload; measure partition size/overhead and adjust bucket duration/shards. Replication multiplies stored data.
- 200 nodes × 60 × 24 × 5 B (float32 plus byte mask) ≈1.44 MB dense node input before copies, edges and serialization.
- Propose local targets of 10k normalized events/s, model RPC p99 <100 ms, fresh-snapshot diagnosis p99 <1 s and top-3 >90% in known-topology single-root tests. These are goals, not assumed results.

Measure sustainable rate separately for local and free-tier deployment, including heap, off-heap, disk, compaction and GC. Review estimates against results. Avoid claiming throughput solely because the API returned quickly while work was shed.

## 8. Zero-cost public deployment

| Environment | Plan |
|---|---|
| Local M1 Max (32 GB) | Docker/K3s development, three Cassandra nodes RF3 with bounded memory; generate training data and run fault/load experiments in stages |
| OCI Always Free ARM64 VM | One K3s node; RF1 Cassandra, Go, Prometheus/Alertmanager, model inference, NATS; small demo workload |
| Cloudflare Pages | Static public dashboard and actual sanitized incident replay |
| GitHub | Source, CI, benchmark results, design and postmortems |

OCI A1 free allowance is approximately 2 ARM OCPUs, 12 GB RAM and 200 GB eligible combined block storage (subject to account/home-region capacity, current terms and idle reclaim). Cassandra itself is Apache-licensed; hosting costs are separate. Target €0/month, review Terraform cost/quotas before provisioning, avoid paid GPUs/managed Kubernetes, check ARM64 images and do not assume permanent VM availability.

**Illustrative total RAM envelope:** Linux/K3s 2 GB; Cassandra 4 GB (heap plus off-heap/cache allowance, development demo not production guideline); Go 0.5 GB; CPU ranker 1.5 GB; reduced application 1 GB; Prometheus/Alertmanager + OTel 1.25 GB; JetStream 0.25 GB; remaining ~1.5 GB. Cassandra's official minimum production recommendation is 8 GB RAM and 2 cores per node, so the 12 GB shared VM is only a constrained prototype. Profile JVM heap/off-heap, compaction and CPU before committing; stage workloads or host only replay if too heavy. Do not claim HA or minimum production sizing for the single-node demo.

Deploy with Terraform + Helm, scoped RBAC, pinned images/model artifacts, private DB/broker/gRPC, resource limits and backups with restore test. Publish the static UI via free HTTPS subdomain. Live read-only API requires a secure stable HTTPS endpoint and rate limits; if unavailable at zero cost, show labeled replay/offline instead. Never expose public arbitrary fault injection; owner-only controlled namespace, quotas, TTL, automatic cleanup.

Dashboard: service graph, user SLO/error budget, real incident timeline, predicted origins and evidence, model fallback and cluster health; explicit live/replay status. Preserve static evidence when the VM is offline or reclaimed.

## 9. Implementation roadmap

| Phase | Deliverable |
|---|---|
| 1 — days 1–5 | Instrumented testbed, SLO rules, Cassandra schemas and partition queries, Go graph/heuristic path |
| 2 — days 6–10 | JetStream replay, checkpoint/dedup, conditional job claims/fencing, gRPC and fallback |
| 3 — weeks 3–4 | Controlled dataset, baselines, temporal GNN, calibration and held-out evaluation |
| 4 — weeks 5–6 | Quorum/compaction/sharding experiments, overload game day, profiling, capacity and postmortem |
| 5 — weeks 7–8 | Free-hosted demo/replay, canary gate/rollback, reproducible benchmark report |

This is a prototype plan, not a delivery guarantee. First prove one end-to-end incident, then add breadth.

```text
sentinel/
├── cmd/{sentinel,experiment-runner}/
├── internal/{telemetry,graph,incident,storage,inference,fallback,slo,resilience,api}/
├── schema/cassandra/
├── proto/
├── ml/{datasets,models,training,evaluation,serving}/
├── experiments/{chaos,load,storage}/
├── config/{prometheus,alertmanager,crd}/
├── deploy/helm/
├── infra/terraform/
├── web/
└── docs/{design,capacity,results,runbooks,postmortems}/
```

## 10. References and success criteria

- [Google SRE: Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [Google SRE: Alerting on SLOs](https://sre.google/workbook/alerting-on-slos/)
- [Google SRE: Non-Abstract Large System Design](https://sre.google/workbook/non-abstract-design/)
- [Google SRE: Handling Overload](https://sre.google/sre-book/handling-overload/)
- [Cassandra CQL data definition: partition/clustering keys](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/ddl.html)
- [Cassandra replication and tunable consistency](https://cassandra.apache.org/doc/latest/cassandra/architecture/dynamo.html)
- [Cassandra time-window compaction](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html)
- [Cassandra hardware requirements](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/hardware.html)
- [OCI Always Free resources](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm)
- [Cloudflare Pages pricing](https://developers.cloudflare.com/pages/functions/pricing/)

**Definition of done:** A reviewer can reproduce a real SLO-impacting incident, inspect Cassandra partition/access patterns, observe a graph-based diagnosis and its safe fallback, see conditional-write/replay/overload tests, and review measured capacity and failure results. The project's strength comes from demonstrated engineering trade-offs, not an installed technology list. Hosting, schema choices, consistency protocols and performance targets must still be validated; no team match is guaranteed.
