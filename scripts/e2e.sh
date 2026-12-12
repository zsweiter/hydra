#!/usr/bin/env bash
# End-to-end test of hydra-scheduler against a real NATS
# JetStream server (and Valkey for the redis store), in
# throwaway containers. Run with make e2e.
#
#   E2E_STORE=sqlite|redis   store of the scheduler (default sqlite)
#   E2E_INSTANCES=n          schedulers sharing the store (redis only)
#   E2E_KILL=1               SIGKILL one instance when the peak is due
#   PEAK, LOOP, CANCEL, LEAD_S, MAX_WAIT_S   see tests/e2e/scheduler
#   E2E_PPROF=1              save a CPU profile of instance 1 (E2E_PPROF_SECONDS, default 30)
#
# Exits non-zero when an occurrence is lost, duplicated or wrong.
set -euo pipefail

cd "$(dirname "$0")/.."
store=${E2E_STORE:-sqlite}
instances=${E2E_INSTANCES:-1}
work=$(mktemp -d)
nats_port=${E2E_NATS_PORT:-14322}
redis_port=${E2E_REDIS_PORT:-16391}
containers=(hydra-e2e-nats)
pids=()

cleanup() {
	for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
	echo "logs and profiles kept in $work"
}
trap cleanup EXIT

if [ "$store" = sqlite ] && [ "$instances" -gt 1 ]; then
	echo "sqlite is single-instance; use E2E_STORE=redis for E2E_INSTANCES>1" >&2
	exit 2
fi

docker run -d --rm --name hydra-e2e-nats -p "$nats_port:4222" nats:2.15.1-alpine -js >/dev/null
dsn="sqlite:$work/e2e.db"
if [ "$store" = redis ]; then
	containers+=(hydra-e2e-valkey)
	docker run -d --rm --name hydra-e2e-valkey -p "$redis_port:6379" valkey/valkey:9.1.2-alpine >/dev/null
	dsn="redis://localhost:$redis_port/0"
fi

tags=""
if [ "${E2E_PPROF:-}" = 1 ]; then tags=pprof; fi # the profiler is not in release builds
make --no-print-directory "scheduler-$store" BIN="$work" EXTRA_TAGS="$tags" >/dev/null
sleep 1

for i in $(seq "$instances"); do
	pprof=""
	if [ "${E2E_PPROF:-}" = 1 ] && [ "$i" = 1 ]; then pprof=127.0.0.1:16060; fi
	BROKER_URL="nats://localhost:$nats_port" SCHEDULE_SOURCES=SCHEDULES STORE="$dsn" \
		ADMIN_ADDR="127.0.0.1:$((18090 + i))" PPROF_ADDR="$pprof" LOG_LEVEL=warn \
		"$work/hydra-scheduler-$store" >"$work/scheduler-$i.log" 2>&1 &
	pids+=($!)
done

kill_pid=0
if [ "${E2E_KILL:-}" = 1 ]; then
	if [ "$instances" -lt 2 ]; then
		echo "E2E_KILL needs E2E_INSTANCES>=2" >&2
		exit 2
	fi
	kill_pid=${pids[1]}
fi
if [ "${E2E_PPROF:-}" = 1 ]; then
	(sleep 1; curl -s -o "$work/cpu.pprof" "http://127.0.0.1:16060/debug/pprof/profile?seconds=${E2E_PPROF_SECONDS:-30}") &
	profiler=$!
fi

status=0
(cd tests/e2e && NATS_URL="nats://localhost:$nats_port" KILL_PID=$kill_pid go run ./scheduler) || status=$?
if [ -n "${profiler:-}" ]; then
	wait "$profiler" || true
	echo "CPU profile: go tool pprof $work/cpu.pprof"
fi

for i in $(seq "$instances"); do
	echo "--- instance $i metrics"
	curl -s "http://127.0.0.1:$((18090 + i))/metrics" 2>/dev/null |
		grep -E '^hydra_(definitions_total\{result="(registered|cancelled|invalid)"|occurrences_(published|claimed)_total|claims_lost_total|publish_errors_total|store_errors_total)' || true
	grep -iE '"level":"(error|warn)"' "$work/scheduler-$i.log" | grep -v 'profiler listening' | head -5 || true
done
exit $status
