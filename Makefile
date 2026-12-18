.PHONY: help install-tools fmt lint fix vet vuln test test-all test-integration bench bench-stores loadtest \
	fuzz e2e e2e-redis e2e-cluster e2e-ackflow e2e-transport bench-scheduler bench-save bench-compare \
	scheduler scheduler-binaries scheduler-images clean

MODULES := . storage/sqlite storage/redis storage/postgres broker/nats gateway/http gateway/client cmd/hydra-scheduler contract/cetest examples tests/e2e

# hydra-scheduler build settings. One binary and image per store
# (redis also covers Valkey and Dragonfly). aarch64 is arm64 in
# Go and Docker platform names.
VERSION    ?= 0.3.1
IMAGE      ?= hydra-scheduler
STORES     ?= sqlite redis postgres
PLATFORMS  ?= linux/amd64,linux/arm64
BIN        := bin
DOCKERFILE := cmd/hydra-scheduler/Dockerfile
# EXTRA_TAGS adds build tags, e.g. pprof for the profiler.
EXTRA_TAGS ?=
TAGS       := timetzdata netgo osusergo $(EXTRA_TAGS)
LDFLAGS    := -s -w -X main.version=$(VERSION)
BUILDX     := docker buildx build -f $(DOCKERFILE) --build-arg VERSION=$(VERSION) --build-arg EXTRA_TAGS="$(EXTRA_TAGS)"

help:
	@echo "make scheduler            two binaries per store for this machine: $(BIN)/hydra-scheduler-<store>[-http]"
	@echo "make scheduler-STORE      just one, e.g. make scheduler-redis or scheduler-redis-http (sqlite needs a C compiler)"
	@echo "make scheduler-binaries   static linux amd64 + arm64 binaries per store in $(BIN)/linux_<arch>/ (Docker)"
	@echo "make scheduler-images     multi-arch images per store, $(IMAGE):$(VERSION)-<store>[-http]; PUSH=1 pushes them"
	@echo "                          STORES, PLATFORMS, VERSION and IMAGE can be overridden"
	@echo "make test | test-all | test-integration | bench | fmt | lint | fix | clean"
	@echo "make install-tools        air (live reload), golangci-lint and govulncheck into GOBIN"
	@echo "make vet | vuln           go vet and govulncheck over every module"
	@echo "make bench-stores         storage benchmarks on SQLite, Valkey, Dragonfly and PostgreSQL (Docker)"
	@echo "make loadtest             fire a peak of LOADTEST schedules due at once (default 1000000)"
	@echo "make fuzz                 run every fuzz target for FUZZTIME (default 30s) each"
	@echo "make e2e                  hydra-scheduler end to end on NATS + SQLite (Docker); e2e-redis, e2e-cluster"
	@echo "make e2e-transport        gateway/client over NATS and over HTTP: e2e, speed, chaos (Docker)"
	@echo "make bench-save           save benchmarks to bench/baseline.txt; bench-compare diffs against it"

fmt:
	gofmt -w .

# Every module of the workspace, and hydra-scheduler with -tags
# http too.
LINT_MODULES := $(MODULES) tests/fuzz

# Dev tools, into GOBIN: air reloads and rebuilds a Go program
# on file changes (air-verse/air); golangci-lint is the linter
# make lint runs; govulncheck reports reachable vulnerabilities
# in the dependencies (make vuln). The linter and the vuln
# checker are pinned, so CI and a developer's machine run the
# same versions.
GOLANGCI_LINT_VERSION ?= v2.16.0
GOVULNCHECK_VERSION   ?= v1.11.0

install-tools:
	go install github.com/air-verse/air@latest
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

lint:
	@for m in $(LINT_MODULES); do echo "lint $$m"; (cd $$m && golangci-lint run ./...) || exit 1; done
	cd cmd/hydra-scheduler && golangci-lint run --build-tags http ./...

# go fix applies its modernizations in rounds and asks for a
# re-run with its exit status, which says nothing about real
# failures: the rounds are bounded here, and make lint and the
# tests are the gate.
fix:
	@for m in $(LINT_MODULES); do echo "fix $$m"; (cd $$m && for i in 1 2 3; do go fix ./... || true; done); done
	cd cmd/hydra-scheduler && for i in 1 2 3; do go fix ./... || true; done

vet:
	@for m in $(LINT_MODULES); do echo "vet $$m"; (cd $$m && go vet ./...) || exit 1; done
	cd cmd/hydra-scheduler && go vet -tags http ./...

# govulncheck checks the dependencies of every module for known
# vulnerabilities reachable from its code (a symbol-level
# check, not a manifest scan). Needs install-tools once.
vuln:
	@for m in $(LINT_MODULES); do echo "vuln $$m"; (cd $$m && govulncheck ./...) || exit 1; done
	cd cmd/hydra-scheduler && govulncheck ./...

test:
	go test -race ./... -v -short

# Unit tests of every module. Redis, Postgres and NATS tests skip
# unless REDIS_ADDR / POSTGRES_DSN / NATS_URL are set;
# test-integration runs them against throwaway containers.
test-all:
	@for m in $(MODULES); do (cd $$m && go vet ./... && go test -race ./...) || exit 1; done
	cd cmd/hydra-scheduler && go vet -tags http ./... && go test -race -tags http ./...

# Throwaway services for the integration tests and store
# benchmarks. The Valkey cluster uses the host network so its
# nodes announce addresses the tests can reach.
CLUSTER_PORTS := 17000 17001 17002
REDIS_ENV     := REDIS_ADDR=localhost:16379 REDIS_CLUSTER_ADDRS=127.0.0.1:17000,127.0.0.1:17001,127.0.0.1:17002
POSTGRES_ENV  := POSTGRES_DSN="postgres://postgres:hydra@localhost:15432/hydra?sslmode=disable"

define services_up
	@docker run -d --rm --name hydra-it-valkey -p 16379:6379 valkey/valkey:9.1.2-alpine >/dev/null
	@docker run -d --rm --name hydra-it-dragonfly -p 16380:6379 docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2 --proactor_threads=2 >/dev/null
	@docker run -d --rm --name hydra-it-postgres -p 15432:5432 -e POSTGRES_PASSWORD=hydra -e POSTGRES_DB=hydra postgres:17.11-alpine >/dev/null
	@docker run -d --rm --name hydra-it-nats -p 14222:4222 nats:2.15.1-alpine -js >/dev/null
	@for p in $(CLUSTER_PORTS); do docker run -d --rm --name hydra-it-cluster-$$p --network host valkey/valkey:9.1.2-alpine \
		valkey-server --port $$p --cluster-enabled yes --cluster-config-file nodes-$$p.conf --save "" >/dev/null; done
	@sleep 1; docker exec hydra-it-cluster-17000 valkey-cli --cluster create $(foreach p,$(CLUSTER_PORTS),127.0.0.1:$(p)) --cluster-replicas 0 --cluster-yes >/dev/null
	@for i in $$(seq 30); do docker exec hydra-it-cluster-17000 valkey-cli -p 17000 cluster info | grep -q cluster_state:ok && break; sleep 1; done
	@for i in $$(seq 30); do docker exec hydra-it-postgres pg_isready -U postgres -d hydra -h 127.0.0.1 >/dev/null 2>&1 && break; sleep 1; done
endef

SERVICES := hydra-it-valkey hydra-it-dragonfly hydra-it-postgres hydra-it-nats $(addprefix hydra-it-cluster-,$(CLUSTER_PORTS))

# Starts Valkey, a Valkey cluster, Dragonfly, PostgreSQL and NATS
# in Docker, runs the tests that need them (the Redis store
# against all three Redis flavours), and removes the containers.
test-integration:
	$(services_up)
	@status=0; \
	(cd storage/redis && $(REDIS_ENV) go test -race -count=1 ./...) || status=1; \
	(cd storage/redis && REDIS_ADDR=localhost:16380 go test -race -count=1 ./...) || status=1; \
	(cd storage/postgres && $(POSTGRES_ENV) go test -race -count=1 ./...) || status=1; \
	(cd broker/nats && NATS_URL=nats://localhost:14222 go test -race -count=1 ./...) || status=1; \
	docker rm -f $(SERVICES) >/dev/null; \
	exit $$status

bench:
	go test -run '^$$' -bench=. ./...

# Storage benchmarks (storagetest.Bench) on every store. ns/op
# is per job or occurrence; FirePeak* is the whole scheduler.
BENCH_N ?= 5000x
bench-stores:
	$(services_up)
	@status=0; \
	(cd storage/sqlite && go test -run '^$$' -bench Store -benchtime $(BENCH_N) .) || status=1; \
	(cd storage/redis && echo "valkey:" && REDIS_ADDR=localhost:16379 go test -run '^$$' -bench Store -benchtime $(BENCH_N) .) || status=1; \
	(cd storage/redis && echo "dragonfly:" && REDIS_ADDR=localhost:16380 go test -run '^$$' -bench Store -benchtime $(BENCH_N) .) || status=1; \
	(cd storage/postgres && $(POSTGRES_ENV) go test -run '^$$' -bench Store -benchtime $(BENCH_N) .) || status=1; \
	docker rm -f $(SERVICES) >/dev/null; \
	exit $$status

# The scheduler alone (memory store, direct delivery): LOADTEST
# schedules all due at the same instant, plus heap and memory
# per schedule.
LOADTEST ?= 1000000
loadtest:
	HYDRA_LOADTEST=$(LOADTEST) go test -run '^$$' -bench 'Fire|Heap|WindowMemory' -benchtime 1x -timeout 30m ./internal/scheduler/

# Fuzz targets: definitions from the wire (contract, bridge),
# rules (parsers), stored header templates and shards. Their
# seed corpora also run with go test.
FUZZTIME ?= 30s
FUZZ_TARGETS := contract:FuzzParseDuration contract:FuzzParseDurationExact contract:FuzzFormatDuration \
	contract:FuzzParseDefinition contract:FuzzParseOccurrence bridge:FuzzDecodeTemplate \
	bridge:FuzzTemplateRoundTrip bridge:FuzzHandle internal/parsers:FuzzCron internal/parsers:FuzzRRule \
	domain:FuzzShard gateway/client:FuzzTransportParity gateway/client:FuzzNATSDefinition \
	gateway/client:FuzzGatewayAnswer
fuzz:
	@for t in $(FUZZ_TARGETS); do \
		pkg=$$(echo $$t | cut -d: -f1); name=$$(echo $$t | cut -d: -f2); echo "== $$pkg $$name"; \
		go test ./$$pkg -run '^$$' -fuzz "^$$name\$$" -fuzztime $(FUZZTIME) || exit 1; \
	done

# hydra-scheduler end to end on NATS (Docker): a peak of PEAK
# reminders due at once, interval loops and cancels; fails on
# any occurrence lost, duplicated or wrong (scripts/e2e.sh).
e2e:
	scripts/e2e.sh
e2e-redis:
	E2E_STORE=redis scripts/e2e.sh
# Three instances on Valkey, one killed when the peak is due.
e2e-cluster:
	E2E_STORE=redis E2E_INSTANCES=3 E2E_KILL=1 scripts/e2e.sh
# A producer and a consumer that acks, naks and terminates, with
# zones, on SQLite (tests/e2e/ackflow).
e2e-ackflow:
	scripts/e2e-ackflow.sh
# The same gateway/client code against the standard image (NATS)
# and the -http one: what fires, speed of each transport, and NATS
# frozen while producers write (tests/e2e/transport).
e2e-transport:
	scripts/e2e-transport.sh
# The scheduler binary on NATS with each store: a peak, a
# sustained load and calendar rules (scripts/bench-scheduler.sh,
# about 70 minutes).
bench-scheduler:
	scripts/bench-scheduler.sh

# Benchmarks of the engine, compared with benchstat.
BENCH_PKGS  := ./internal/... ./bridge/ ./contract/
BENCH_COUNT ?= 6
BENCHSTAT   := go run golang.org/x/perf/cmd/benchstat@latest
bench-save:
	@mkdir -p bench
	go test -run '^$$' -bench . -benchmem -count $(BENCH_COUNT) $(BENCH_PKGS) | tee bench/baseline.txt
bench-compare:
	go test -run '^$$' -bench . -benchmem -count $(BENCH_COUNT) $(BENCH_PKGS) | tee bench/current.txt
	$(BENCHSTAT) bench/baseline.txt bench/current.txt

# Native builds with the host toolchain, static like the image
# so they run on any Linux of the same architecture. Only the
# SQLite build uses CGO.
# The -http builds compile in the HTTP gateway (build tag http).
scheduler: $(addprefix scheduler-,$(STORES) $(addsuffix -http,$(STORES)))

scheduler-sqlite scheduler-sqlite-http: scheduler-sqlite%:
	CGO_ENABLED=1 go build -trimpath -tags "$(TAGS) hydra_scheduler sqlite sqlite_omit_load_extension $(if $*,http)" \
		-ldflags "$(LDFLAGS) -linkmode external -extldflags -static" \
		-o $(BIN)/hydra-scheduler-sqlite$* ./cmd/hydra-scheduler

scheduler-redis scheduler-postgres: scheduler-%:
	CGO_ENABLED=0 go build -trimpath -tags "$(TAGS) hydra_scheduler $*" -ldflags "$(LDFLAGS)" \
		-o $(BIN)/hydra-scheduler-$* ./cmd/hydra-scheduler

scheduler-redis-http scheduler-postgres-http: scheduler-%-http:
	CGO_ENABLED=0 go build -trimpath -tags "$(TAGS) hydra_scheduler $* http" -ldflags "$(LDFLAGS)" \
		-o $(BIN)/hydra-scheduler-$*-http ./cmd/hydra-scheduler

# Cross-compiled in Docker (tonistiigi/xx, no QEMU needed), so
# no local cross toolchain is required for arm64.
scheduler-binaries:
	@for s in $(STORES); do for h in 0 1; do \
		$(BUILDX) --build-arg STORE=$$s --build-arg HTTP=$$h --platform $(PLATFORMS) --target binary --output type=local,dest=$(BIN) . || exit 1; \
	done; done

# Tags $(IMAGE):$(VERSION)-<store>[-http] and $(IMAGE):<store>[-http]. Loading
# a multi-arch image locally needs Docker's containerd image
# store; otherwise build with PUSH=1 and IMAGE set to a registry
# repository.
scheduler-images:
	@for s in $(STORES); do for h in "" -http; do \
		$(BUILDX) --build-arg STORE=$$s --build-arg HTTP=$$([ -n "$$h" ] && echo 1 || echo 0) --platform $(PLATFORMS) \
			-t $(IMAGE):$(VERSION)-$$s$$h -t $(IMAGE):$$s$$h $(if $(PUSH),--push,--load) . || exit 1; \
	done; done

clean:
	rm -rf $(BIN)
