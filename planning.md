# Aitia: implementation plan and status

This file tracks what is built and what remains, measured against [`docs/design/aitia-design-v2.md`](docs/design/aitia-design-v2.md) ("the design"). Section numbers (§) refer to the design. Update this file whenever work lands.

**Legend:** ✅ done and tested · 🟡 partial or stand-in · ⬜ not started

## Snapshot

| Phase (design §9) | Scope | Status |
|---|---|---|
| 1: days 1–5 | Testbed, SLO rules, Cassandra schemas and queries, Go graph and heuristic path | 🟡 Mostly done. The Kubernetes testbed is missing. |
| 2: days 6–10 | JetStream replay, checkpoint/dedup, conditional job claims and fencing, gRPC and fallback | 🟡 Claims, fencing and fallback are done. JetStream, checkpoints and gRPC are missing. |
| 3: weeks 3–4 | Dataset, baselines, temporal GNN, calibration, held-out evaluation | 🟡 Model architecture only. |
| 4: weeks 5–6 | Quorum, compaction and sharding experiments, overload game day, profiling, capacity, postmortem | ⬜ |
| 5: weeks 7–8 | Free-hosted demo or replay, canary gate and rollback, benchmark report | ⬜ |

**End-to-end today:** synthetic telemetry → windowing → snapshot → alert → incident → fenced diagnosis job → heuristic ranking → published timeline, on either the in-memory store or Cassandra 5.0.

---

## 1. Implemented

### 1.1 Go control plane (§2, §4)

| Item | Where | Notes |
|---|---|---|
| Entry point and wiring, graceful shutdown | `cmd/aitia/main.go` | Flags with `AITIA_*` environment-variable defaults (`internal/config`) |
| Normalized event schema and validation | `internal/telemetry/event.go` | Validation errors are permanent and never retried |
| Windowing: 5 s buckets, 10 s lateness, 60-slot ring | `internal/telemetry/aggregator.go` | Per-service watermarks; idle sources (>1 min) don't hold back the snapshot watermark |
| Deduplication by stable event ID | same | Bounded FIFO set; reservoir sampling is keyed on the event ID so replays give the same result |
| Feature vector F=24 with masks | `internal/telemetry/features.go` | 8 features come from spans; the rest come from matching metric names; missing data is masked, never invented |
| Edge features (10) and 15 min edge TTL | `aggregator.go` (`Edges`) | 60 s horizon |
| Bounded, service-partitioned ingestion queues | `internal/telemetry/pipeline.go` | **Stand-in for JetStream.** Returns 429 when full and counts rejected events |
| Immutable snapshots with deterministic IDs | `internal/graph/snapshot.go` | Node limit enforced |

### 1.2 Incident lifecycle and reliability (§4)

| Item | Where | Notes |
|---|---|---|
| State machine from §4 | `internal/incident/model.go` | Illegal transitions are rejected |
| Stable incident ID from alert identity | same | Repeated Alertmanager notifications map to one incident |
| Job key `JOB#<snapshot>#<model>`, created with insert-if-not-exists | `reconciler.go`, stores | Rankings per incident are capped (`-max-rankings`) |
| Lease, claim ID and fencing token | stores (`ClaimJob`) | Claims check the version; an expired lease can be taken over; an ambiguous result is resolved by re-reading and matching the claim ID |
| Fenced completion and publication intent in one conditional write | stores (`CompleteJob`) | A stale worker is refused (tested) |
| Idempotent publication | `reconciler.go` (`publish`) | Timeline event IDs are deterministic; `MarkPublished` uses CAS; the work pointer is deleted last |
| Work pointers and recovery sweeper | `Sweep`, `PendingWork` | Scans a configurable lookback window of hour buckets |
| Circuit breaker and jittered retry | `internal/resilience` | Permanent errors aren't retried |

### 1.3 Cassandra (§3)

| Item | Where | Notes |
|---|---|---|
| Keyspace and tables from §3.2 | `schema/cassandra/*.cql` | Embedded; `-cassandra-migrate` sets RF and datacenter |
| `incident_records`, `incidents_by_day`, `work_by_bucket`, `snapshots_by_bucket`, `snapshot_chunks` | `internal/storage/cassandra.go` | LWT at `LOCAL_SERIAL`, ordinary reads and writes at `LOCAL_QUORUM`, serial reads for rows changed by LWT |
| Chunked snapshots: chunks first, manifest last, checksum verified on read | same | 256 KiB chunks, at most 64 chunks, 30-day TTL |
| Incident history TTL of 180 days | same | |
| In-memory store with the same compare-and-set semantics | `internal/storage/memory.go` | |
| Shared conformance suite | `internal/storage/store_test.go` | Passed against Cassandra 5.0 locally; also a CI job |

**Change from the design:** `incident_records.spec` (blob) stores the immutable job spec: snapshot cutoff, model version and enqueue time.

### 1.4 Diagnosis (§6)

| Item | Where | Notes |
|---|---|---|
| Ranking contract (`Result`, `Candidate`, statuses) | `internal/inference/ranker.go` | Heuristic results are marked `calibrated=false`; results are checked for unknown services and non-finite scores |
| Composite ranker: model deadline, circuit breaker, fallback | same | The model slot is empty today |
| Deterministic heuristic fallback | `internal/fallback/heuristic.go` | Robust median/MAD z-scores, a penalty when a callee is also anomalous, an onset bonus, and abstention |
| gRPC contract | `proto/aitia/v1/ranker.proto` | No code generated yet |
| TD-GAT model: GRU(64) → 128 → 2 directed edge-aware attention layers → MLP | `ml/aitia_ml/models/tdgat.py` | Plain PyTorch, untrained; loss and probabilities are normalized per graph |
| Model-side request validation | `ml/aitia_ml/serving/validate.py` | Tested |

### 1.5 SLOs and observability (§5)

| Item | Where | Notes |
|---|---|---|
| Burn-rate math and multi-window evaluation, including the no-data case | `internal/slo` | Tested |
| Prometheus recording and alert rules (14.4×/6× page, 1× ticket, missing SLI) | `config/prometheus/slo_rules.yml` | Checked with `promtool` |
| Alertmanager routing: Aitia webhook plus independent on-call receiver | `config/alertmanager/alertmanager.yml` | The on-call receiver is a placeholder |

### 1.6 API, tooling and delivery

| Item | Where | Notes |
|---|---|---|
| Public read-only API and a separate private ingestion listener | `internal/api` | Request deadlines, body and page limits |
| Experiment runner: in-process mode and live `-post` replay | `cmd/experiment-runner` | Synthetic 6-service topology (`internal/sim`) |
| Dockerfile (distroless, non-root), compose stack, Makefile | root, `deploy/local` | The compose stack hasn't been brought up as a whole yet |
| CI: gofmt, vet, race tests, experiment, Cassandra, pytest with CPU torch, promtool | `.github/workflows/ci.yml` | |

### 1.7 Test evidence so far

- `go test -race ./...` passes.
- The Cassandra conformance suite and a full server run against Cassandra 5.0 pass locally.
- The heuristic puts the injected root first for 5 services × 3 seeds on synthetic data, and abstains when there is no fault. This is a smoke test, not a benchmark.
- `promtool test rules` passes.
- `pytest` validation tests pass. **The TD-GAT test has not run locally yet** (torch isn't installed here); CI installs it.

---

## 2. Remaining work

Items are in suggested order. ⚠️ marks a gap that weakens a reliability claim the design makes.

### Phase 1: finish

- ⬜ **Finish the rename to Aitia:** rename the GitHub repository (for example to `aitia`), then update the Go module path in `go.mod`, the imports and the proto `go_package` to match. Until then the module path keeps the old repository name.
- ⬜ **Kubernetes testbed:** 5–8 instrumented services on K3s, exporting `http_requests_total{service,code}` and OpenTelemetry traces. Add scrape configs to `prometheus.yml`.
- ⬜ **Black-box checkout probe** (§5).
- ⬜ **OpenTelemetry Collector → ingestion:** convert OTLP spans and metrics into `telemetry.Event`. Caller→callee pairs must come only from reliable parent/child span relations.
- ⬜ **`telemetry_by_bucket` writes and reads:** sharding `stableHash(eventID) mod S`, bounded concurrent reads across shards and buckets, and a heap merge (§3.2–3.3). The table exists but nothing uses it.
- ⬜ Bring up `deploy/local/docker-compose.yml` end to end, and add an RF3 variant (three Cassandra nodes with bounded heaps).
- ⬜ API handler tests (`internal/api` has none).

### Phase 2: durability and the model path

- ⬜ ⚠️ **NATS JetStream:** replace `telemetry.Pipeline` with a JetStream consumer that keeps the service partitioning, uses bounded buffers, and counts duplicates and late events.
- ⬜ ⚠️ **Checkpoints before acknowledgement** (§4 event flow, step 5): a versioned conditional write to `checkpoints` holding the offset together with aggregate and dedup state. Advance only a contiguous checkpoint; freeze state before serializing it; cap its size. Report gaps when retention or the dedup horizon is exceeded. *Today a restart loses window state.*
- ⬜ ⚠️ **Alerts over durable messaging:** the design ingests triggers through durable messaging and acknowledges only after the job row and work pointer are written. Today the webhook is synchronous (Alertmanager retries on non-2xx).
- ⬜ **gRPC:** generate Go and Python code (`make proto`), add an `inference.Remote` client (snapshot → `RankRequest`, deadline passed through), and implement `RootCauseRankerServicer`. Wire it to `-model-addr`, which today only logs a warning.
- ⬜ Propagate deadlines into CQL queries (context is passed through; confirm per-query timeouts under load).
- ⬜ Separate critical incident workers from bulk ingestion (§4 overload controls); add per-scope rate limits.
- ⬜ **Sweeper cursor and backlog metrics:** track the sweep position, alert on unresolved old work, and scan pages beyond the lookback window.
- ⬜ Concurrency between jobs of the same incident: two jobs can interleave lifecycle transitions. Decide whether to serialize jobs per incident.
- ⬜ Go fuzz tests (`go test -fuzz`) for event validation and the Alertmanager payload.
- ⬜ A Prometheus `/metrics` endpoint (today counters are JSON at `/internal/v1/stats`).

### Phase 3: ML

- ⬜ **Chaos orchestrator** (`experiments/chaos`): warmup → baseline → verified fault → observe → cleanup → recovery. Store seeds, topology, image digest, severity and timestamps separately from model input.
- ⬜ **Dataset pipeline** (`ml/aitia_ml/datasets`): export snapshots to Parquet with labels; split whole incidents into train, validation, calibration and test; add held-out service and topology tests.
- ⬜ **Training** (`ml/aitia_ml/training`): standardize with train-only or healthy-baseline statistics.
- ⬜ **Baselines:** max anomaly, the current heuristic, PageRank, GRU-only, TD-GAT.
- ⬜ **Evaluation** (`ml/aitia_ml/evaluation`): top-1, top-3, MRR, NLL, Brier score, risk–coverage, latency.
- ⬜ **Calibration:** held-out temperature, and acceptance thresholds for abstention.
- ⬜ Optional ablations: margin ranking loss, masked auxiliary symptom prediction.

### Phase 4: experiments and capacity (§7)

- ⬜ Hot partitions: S = 1/4/8/16 shards; p99 writes, read fan-out, per-node load.
- ⬜ Replication: RF3, `LOCAL_ONE` vs `LOCAL_QUORUM`, losing one or two nodes.
- ⬜ Fencing under contention: many concurrent claimers, ambiguous LWT timeouts injected.
- ⬜ Idempotency: duplicated and reordered deliveries, crash before acknowledgement; check that the final graph is equivalent.
- ⬜ TTL and compaction: tombstones, SSTables, disk and CPU, read and write amplification.
- ⬜ Broker, Cassandra and model outages: bounded backlog and honest degraded status.
- ⬜ Overload game day with k6: offered vs admitted goodput, p99, drops, queue depth, RSS.
- ⬜ Profiling (pprof, execution trace, cgroup metrics) on one bottleneck; before/after numbers and a blameless postmortem in `docs/postmortems/`.
- ⬜ Check the NALSD capacity estimates against measurements (`docs/capacity/`).

### Phase 5: hosting and release safety (§8)

- ⬜ Helm chart (`deploy/helm`): pinned images, resource limits, scoped RBAC, private services.
- ⬜ Terraform (`infra/terraform`): OCI Always Free ARM64 VM with K3s, with a quota and cost review before `apply`. Check ARM64 images.
- ⬜ Static dashboard (`web/`): service graph, SLO and error budget, timeline, predicted origins with evidence, fallback status, explicit live/replay label.
- ⬜ Public replay or read-only API with rate limits; never expose fault injection.
- ⬜ Canary gate for backend and model versions; pause or roll back on regressions in latency, errors or coverage.
- ⬜ Backup and restore test, consistent with `gc_grace_seconds`.
- ⬜ Reproducible benchmark report in `docs/results/`.

---

## 3. Known limitations of the current code

- Window and dedup state are in memory only, so a restart loses them until checkpoints exist.
- All rankings come from the heuristic; no trained model is served.
- One scope per process.
- Telemetry is not stored in Cassandra yet; only incidents, jobs, work pointers and snapshots are.
- Incident, event and job payloads are plain JSON without a schema version or checksum (snapshots have a checksum); the design asks for typed payloads with both.
- The experiment runner's synthetic topology is not a substitute for the Kubernetes and chaos testbed.

## 4. Suggested next three tasks

1. Checkpoints before acknowledgement, together with JetStream (closes the biggest reliability gap).
2. Generate the gRPC code and serve the untrained TD-GAT behind the composite ranker, proving the model path and its fallback under a 500 ms deadline.
3. Kubernetes testbed with OpenTelemetry Collector ingestion, so that real faults produce real snapshots for the dataset.
