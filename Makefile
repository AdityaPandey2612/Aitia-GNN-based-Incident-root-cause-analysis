.PHONY: all build test test-cassandra race vet fmt lint run demo experiment ml-test promtool proto compose-up compose-down clean

GO ?= go
BIN := bin

all: vet test build

build:
	$(GO) build -o $(BIN)/sentinel ./cmd/sentinel
	$(GO) build -o $(BIN)/experiment-runner ./cmd/experiment-runner

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w cmd internal schema

run: ## sentinel with the in-memory store
	$(GO) run ./cmd/sentinel

experiment: ## in-process end-to-end fault experiment
	$(GO) run ./cmd/experiment-runner

demo: ## replay the experiment against a running `make run`
	$(GO) run ./cmd/experiment-runner -post http://127.0.0.1:9090

test-cassandra: ## conformance suite against Cassandra on localhost:9042
	SENTINEL_CASSANDRA_TEST_HOSTS=127.0.0.1 $(GO) test -count=1 -run Cassandra -v ./internal/storage/

ml-test:
	cd ml && python -m pytest -q

promtool:
	cd config/prometheus && promtool check rules slo_rules.yml && promtool test rules slo_rules_test.yml

proto: ## requires protoc, protoc-gen-go and protoc-gen-go-grpc
	protoc -I proto --go_out=. --go_opt=module=github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis \
		--go-grpc_out=. --go-grpc_opt=module=github.com/AdityaPandey2612/Sentinel-GNN-based-Incident-root-cause-analysis \
		proto/sentinel/v1/ranker.proto

compose-up:
	docker compose -f deploy/local/docker-compose.yml up --build -d

compose-down:
	docker compose -f deploy/local/docker-compose.yml down

clean:
	rm -rf $(BIN)
