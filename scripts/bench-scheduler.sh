#!/usr/bin/env bash
# Benchmark of the hydra-scheduler binary (release build) with a
# real NATS JetStream and each store, in throwaway containers
# whose data lives under the work directory. Two loads, each on
# a fresh environment:
#
#   peak     tests/e2e/scheduler: PEAK "once" definitions due at the
#            same second, LOOP intervals, CANCEL cancels
#   sustain  tests/e2e/sustain: N interval schedules every
#            PERIOD_S, spread evenly (N/PERIOD_S occurrences/s)
#   rules    tests/e2e/rules: RULES_N cron and RRULE schedules
#            every minute in 8 zones, spread over the minute
#            (RULES_N/60 occurrences/s), each occurrence checked
#            against its expected instant
#
# For each run it keeps the report (JSON), the scheduler's
# metrics, its CPU and memory sampled every 2 s, and the store
# size, and prints a summary table at the end.
#
#   BENCH_STORES   default "sqlite redis postgres"
#   BENCH_MODES    default "peak sustain rules"
#   BENCH_DIR      where to keep results (default a new temp dir)
#   PEAK LOOP CANCEL LEAD_S MAX_WAIT_S     see tests/e2e/scheduler
#   N PERIOD_S SUSTAIN_LEAD_S MEASURE_S    see tests/e2e/sustain
#   RULES_N RULES_LEAD_S                   see tests/e2e/rules
#
# Run with make bench-scheduler.
set -euo pipefail

cd "$(dirname "$0")/.."
root=$(pwd)
stores=${BENCH_STORES:-sqlite redis postgres}
modes=${BENCH_MODES:-peak sustain rules}
base=${BENCH_DIR:-$(mktemp -d)}
mkdir -p "$base/bin"
nats_port=14522 redis_port=16491 pg_port=15532 admin=127.0.0.1:18290
containers=(hydra-bench-nats hydra-bench-valkey hydra-bench-postgres)
pid="" sampler=""

stop_all() {
	if [ -n "$sampler" ]; then kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; sampler=""; fi
	if [ -n "$pid" ]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; pid=""; fi
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap 'stop_all; echo "results in $base"' EXIT

for store in $stores; do
	make --no-print-directory "scheduler-$store" BIN="$base/bin" >/dev/null
done

for store in $stores; do
	for mode in $modes; do
		work="$base/$store-$mode"
		mkdir -p "$work/nats"
		echo "=== $store $mode"

		docker run -d --rm --name hydra-bench-nats -p "127.0.0.1:$nats_port:4222" \
			-v "$work/nats:/data" nats:2.15.1-alpine -js -sd /data >/dev/null
		case $store in
		sqlite) dsn="sqlite:$work/hydra.db" ;;
		redis)
			docker run -d --rm --name hydra-bench-valkey -p "127.0.0.1:$redis_port:6379" valkey/valkey:9.1.2-alpine >/dev/null
			dsn="redis://127.0.0.1:$redis_port/0"
			;;
		postgres)
			mkdir -p "$work/pg"
			docker run -d --rm --name hydra-bench-postgres -p "127.0.0.1:$pg_port:5432" \
				-e POSTGRES_PASSWORD=hydra -e POSTGRES_DB=hydra -v "$work/pg:/var/lib/postgresql/data" \
				postgres:17.11-alpine >/dev/null
			until docker exec hydra-bench-postgres pg_isready -U postgres -d hydra -h 127.0.0.1 >/dev/null 2>&1; do sleep 0.5; done
			dsn="postgres://postgres:hydra@127.0.0.1:$pg_port/hydra?sslmode=disable"
			;;
		esac
		sleep 1

		BROKER_URL="nats://127.0.0.1:$nats_port" SCHEDULE_SOURCES=SCHEDULES STORE="$dsn" \
			ADMIN_ADDR="$admin" LOG_LEVEL=warn \
			"$base/bin/hydra-scheduler-$store" >"$work/scheduler.log" 2>&1 &
		pid=$!
		# epoch, CPU ticks (user+system), RSS in kB
		(
			ticks() { awk '{print $14+$15}' "/proc/$pid/stat"; }
			while kill -0 "$pid" 2>/dev/null; do
				echo "$(date +%s) $(ticks) $(awk '/^VmRSS/{print $2}' "/proc/$pid/status")" >>"$work/proc.tsv"
				sleep 2
			done
		) 2>/dev/null &
		sampler=$!

		status=0
		case $mode in
		peak)
			(cd tests/e2e && NATS_URL="nats://127.0.0.1:$nats_port" PEAK=${PEAK:-100000} LOOP=${LOOP:-2000} \
				CANCEL=${CANCEL:-500} LEAD_S=${LEAD_S:-60} MAX_WAIT_S=${MAX_WAIT_S:-180} \
				go run ./scheduler) >"$work/report.json" 2>"$work/driver.log" || status=$?
			;;
		sustain)
			(cd tests/e2e && NATS_URL="nats://127.0.0.1:$nats_port" N=${N:-1000000} PERIOD_S=${PERIOD_S:-300} \
				LEAD_S=${SUSTAIN_LEAD_S:-300} MEASURE_S=${MEASURE_S:-300} \
				go run ./sustain) >"$work/report.json" 2>"$work/driver.log" || status=$?
			;;
		rules)
			(cd tests/e2e && NATS_URL="nats://127.0.0.1:$nats_port" N=${RULES_N:-200000} \
				LEAD_S=${RULES_LEAD_S:-120} MEASURE_S=${MEASURE_S:-300} \
				go run ./rules) >"$work/report.json" 2>"$work/driver.log" || status=$?
			;;
		esac
		echo "$status" >"$work/status"
		awk '/^VmHWM/{print $2}' "/proc/$pid/status" >"$work/hwm_kb" 2>/dev/null || true
		curl -s "http://$admin/metrics" >"$work/metrics.txt" || true
		case $store in
		sqlite) du -sk "$work"/hydra.db* | awk '{s+=$1} END{print s}' >"$work/store_kb" ;;
		redis) docker exec hydra-bench-valkey valkey-cli INFO memory | awk -F: '/^used_memory:/{print int($2/1024)}' >"$work/store_kb" ;;
		postgres) docker exec hydra-bench-postgres psql -U postgres -d hydra -tAc "select pg_database_size('hydra')/1024" >"$work/store_kb" ;;
		esac
		tail -3 "$work/driver.log"
		stop_all
		# Container files are root's: removed from a container.
		docker run --rm -v "$work:/w" --entrypoint sh nats:2.15.1-alpine -c 'rm -rf /w/nats /w/pg' || true
	done
done

python3 "$root/scripts/bench-scheduler-summary.py" "$base"
