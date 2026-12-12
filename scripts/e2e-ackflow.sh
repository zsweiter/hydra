#!/usr/bin/env bash
# End-to-end test of an application on hydra-scheduler: a
# producer of definitions and a consumer that acks, naks, leaves
# unanswered and terminates occurrences (tests/e2e/ackflow),
# against a real NATS JetStream in a throwaway container, with
# the SQLite store. Both run with go run. Run with
# make e2e-ackflow.
#
#   E2E_NATS_PORT   host port of the throwaway NATS (default 14422)
#
# Exits non-zero when a delivery, a zone or a log differs.
set -euo pipefail

cd "$(dirname "$0")/.."
work=$(mktemp -d)
nats_port=${E2E_NATS_PORT:-14422}
container=hydra-e2e-ackflow-nats
pid=""

cleanup() {
	# go run does not pass signals on: stop its process group.
	if [ -n "$pid" ]; then kill -TERM -- "-$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
	docker rm -f "$container" >/dev/null 2>&1 || true
	echo "scheduler log kept in $work/scheduler.log"
}
trap cleanup EXIT

docker run -d --rm --name "$container" -p "127.0.0.1:$nats_port:4222" nats:2.15.1-alpine -js >/dev/null

BROKER_URL="nats://127.0.0.1:$nats_port" SCHEDULE_SOURCES=SCHEDULES STORE="sqlite:$work/ackflow.db" \
	ADMIN_ADDR=127.0.0.1:18190 LOG_LEVEL=info \
	CGO_ENABLED=1 setsid go run -tags "hydra_scheduler sqlite sqlite_omit_load_extension" ./cmd/hydra-scheduler >"$work/scheduler.log" 2>&1 &
pid=$!

status=0
(cd tests/e2e && NATS_URL="nats://127.0.0.1:$nats_port" SCHEDULER_LOG="$work/scheduler.log" go run ./ackflow) || status=$?

echo "--- scheduler metrics"
curl -s http://127.0.0.1:18190/metrics | grep -E '^hydra_(definitions_total|occurrences_published_total|schedules_rezoned_total)' || true
exit $status
