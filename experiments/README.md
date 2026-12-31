# Experiments

- `chaos/` — Chaos Mesh fault manifests (CPU, memory, pod failure, connection pool)
- `load/` — k6 load scripts
- `storage/` — Cassandra sharding / consistency / compaction benchmarks

Today, `go run ./cmd/experiment-runner` runs a deterministic synthetic smoke experiment.
