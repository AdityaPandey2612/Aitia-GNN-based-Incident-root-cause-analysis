# Aitia: distributed incident diagnosis

*Aitia* (Greek αἰτία, "cause") is the root of *etiology*, the study of what causes a disease. Aitia finds the cause behind an incident.

Aitia detects user-facing SLO degradation, rebuilds the service dependency graph from traces, and ranks the most likely incident origins. Ranking uses a temporal graph neural network, and a deterministic fallback takes over when the model is unavailable. Aitia aims to stay honest and useful when telemetry is missing, the database is slow, or the model fails.

**Status:** phase 1 starter. This is a prototype, not a production system. The full design is in [`docs/design/aitia-design-v2.md`](docs/design/aitia-design-v2.md).

## What works today

| Area | State |
|---|---|
| Telemetry windowing (5 s buckets, 10 s lateness, 60-slot ring, per-service watermarks, dedup, masks) | ✅ `internal/telemetry` |
| Immutable graph snapshots (N×60×24 node features + masks, directed edges with features) | ✅ `internal/graph` |
| Incident lifecycle and reconciler: idempotent alerts, leased jobs, **fencing tokens**, fenced completion, publication intent, recovery sweeper | ✅ `internal/incident` |
| Cassandra store (LWT at `LOCAL_SERIAL`, `LOCAL_QUORUM`, chunked and checksummed snapshots, work pointers) | ✅ `internal/storage`, tested against Cassandra 5.0 |
| In-memory store with the same CAS semantics (shared conformance suite) | ✅ |
| Deterministic heuristic fallback (robust anomaly z-scores, explained-away callee penalty, abstention) | ✅ `internal/fallback` |
| Composite ranker (model deadline, circuit breaker, fallback) | ✅ `internal/inference` |
| SLO burn-rate math, plus Prometheus multi-window rules with `promtool` unit tests | ✅ `internal/slo`, `config/prometheus` |
| Read-only public API and a separate private ingestion listener | ✅ `internal/api` |
| gRPC contract for the model | ✅ `proto/aitia/v1/ranker.proto` (client and server not generated yet) |
| TD-GAT model (GRU, then directed edge-aware attention, then MLP; per-graph softmax loss) | ✅ `ml/aitia_ml/models/tdgat.py` (untrained) |
| NATS JetStream, durable checkpoints, gRPC model client, Helm/Terraform, dashboard | ⏳ phases 2–5 |

## Quick start

Requirements: Go 1.23+. Python 3.11+ is optional (for `ml/`), and so is Docker (for the local stack).

### Run the end-to-end experiment

```bash
go run ./cmd/experiment-runner -fault inventory-db
```

This generates synthetic telemetry for a 6-service checkout topology, injects a latency and error fault, fires an SLO alert, and runs the real reconciler with the in-memory store. It prints the ranked origins next to the ground truth:

```
diagnosis: status=FALLBACK method=heuristic-v1 calibrated=false
  1. inventory-db   score=55.000  <- injected fault (ground truth)
  2. catalog        score=17.500
  ...
```

### Run the service

```bash
go run ./cmd/aitia
```

In a second terminal, replay the experiment against the running server:

```bash
go run ./cmd/experiment-runner -post http://127.0.0.1:9090 -fault payment
```

Then read the results from the public API:

```bash
curl -s "localhost:8080/api/v1/incidents?day=2026-12-31"
```

```bash
curl -s localhost:8080/api/v1/incidents/<id>
```

Internal counters are on the private listener:

```bash
curl -s localhost:9090/internal/v1/stats
```

| Listener | Default | Routes |
|---|---|---|
| Public (read-only) | `:8080` | `GET /healthz`, `GET /readyz`, `GET /api/v1/incidents`, `GET /api/v1/incidents/{id}` |
| Internal (never expose) | `127.0.0.1:9090` | `POST /internal/v1/alerts` (Alertmanager webhook), `POST /internal/v1/telemetry` (JSON event batch), `GET /internal/v1/stats` |

Every flag has an `AITIA_*` environment variable. Run `go run ./cmd/aitia -h` to see them.

### With Cassandra

```bash
docker run -d --name cassandra -p 9042:9042 -e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=200M cassandra:5.0
```

Once Cassandra accepts connections (about a minute), start Aitia against it:

```bash
go run ./cmd/aitia -store cassandra -cassandra-migrate
```

Run the store conformance suite against the same instance:

```bash
make test-cassandra
```

The full local stack (Cassandra, NATS, Prometheus, Alertmanager, Aitia) is in [`deploy/local/docker-compose.yml`](deploy/local/docker-compose.yml):

```bash
make compose-up
```

## Development

```bash
make all        # vet + test + build
make race       # go test -race ./...
make ml-test    # pytest (the TD-GAT test needs torch)
make promtool   # check + unit-test the Prometheus SLO rules
```

## Layout

```text
cmd/aitia/            control-plane entry point
cmd/experiment-runner/   deterministic fault experiment / live replay driver
internal/telemetry/      events, validation, windowed aggregation, ingestion pipeline
internal/graph/          immutable snapshots
internal/incident/       lifecycle, jobs, fencing, reconciler, Store interface
internal/storage/        Cassandra + in-memory stores, conformance tests
internal/inference/      ranking contract, composite ranker
internal/fallback/       deterministic heuristic ranker
internal/slo/            burn-rate math, multi-window evaluation
internal/resilience/     circuit breaker, jittered retry
internal/api/            public read-only + private ingestion HTTP
internal/sim/            synthetic topology/fault generator
schema/cassandra/        CQL keyspace + tables (embedded for -cassandra-migrate)
proto/aitia/v1/       RankRootCauses gRPC contract
ml/                      PyTorch TD-GAT, request validation, serving skeleton
config/                  Prometheus SLO rules (+ promtool tests), Alertmanager
deploy/, infra/, web/    local compose; Helm/Terraform/dashboard placeholders
docs/                    design, capacity, results, runbooks, postmortems
```

## Design notes and deviations

- **Ingestion** runs on bounded, service-partitioned in-process queues. They stand in for JetStream, which arrives in phase 2 together with checkpoint-before-ack. If a queue is full, the request gets HTTP 429 and its events are not queued. Duplicate events are deduplicated by stable ID.
- **Lateness** is judged per service. The snapshot watermark is the minimum progress over active services, minus the lateness allowance, so one fast partition can't make other services' events late. Services that are idle for over a minute don't hold the watermark back.
- **`incident_records.spec`**: this column is not in the design draft. It holds the immutable job spec (snapshot cutoff, model version, enqueue time) so that a recovering worker can find the job's snapshot.
- **Job ownership** lives only in Cassandra. Every change to a job row is an LWT. A claim is checked by re-reading the row and matching the claim ID, which also resolves ambiguous LWT timeouts. Fenced completion and the publication intent are written in one conditional update.
- **Heuristic scores** are not probabilities. A ranking is marked `calibrated` only when it comes from a calibrated model, and no model ranking is ever reported unless the model actually produced it.
- **Timeline times** come from the reconciler clock. When the experiment replays synthetic 2026-12-31T12:00Z telemetry against a live server, the publication event therefore carries the wall-clock time.

## Non-goals

Autonomous remediation, proof of causation, arbitrary multi-root diagnosis, and node-level HA on a single free VM. See design §1.
