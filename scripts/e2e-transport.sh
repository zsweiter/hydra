#!/usr/bin/env bash
# The same gateway/client code against hydra-scheduler's two
# ingresses, on a real NATS JetStream server in a throwaway
# container: the standard image (definitions from NATS), then the
# -http one (definitions over HTTP). Each run checks what fires
# (e2e), measures calls and applied definitions (bench) and
# freezes NATS while producers write (chaos); then both are
# printed side by side. Run with make e2e-transport.
#
#   E2E_STORE=sqlite|redis   store of the scheduler (default sqlite)
#   N, CONC                  see tests/e2e/transport
#   E2E_CHAOS=0              skip the chaos run
#
# Exits non-zero when an occurrence is lost, duplicated or wrong,
# or a change the client was told succeeded is not applied.
set -euo pipefail

cd "$(dirname "$0")/.."
store=${E2E_STORE:-sqlite}
work=$(mktemp -d)
nats_port=${E2E_NATS_PORT:-14323}
redis_port=${E2E_REDIS_PORT:-16392}
gateway=127.0.0.1:18189
containers=(hydra-e2e-transport-nats)
pid=""

cleanup() {
	[ -n "$pid" ] && kill "$pid" 2>/dev/null || true
	docker unpause hydra-e2e-transport-nats >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
	echo "logs and reports kept in $work"
}
trap cleanup EXIT

docker run -d --rm --name hydra-e2e-transport-nats -p "$nats_port:4222" nats:2.15.1-alpine -js >/dev/null
if [ "$store" = redis ]; then
	containers+=(hydra-e2e-transport-valkey)
	docker run -d --rm --name hydra-e2e-transport-valkey -p "$redis_port:6379" valkey/valkey:9.1.2-alpine >/dev/null
fi
make --no-print-directory "scheduler-$store" "scheduler-$store-http" BIN="$work" >/dev/null
(cd tests/e2e && go build -o "$work/transport" ./transport)
sleep 1
export NATS_URL="nats://localhost:$nats_port"
"$work/transport" setup

chaos=hydra-e2e-transport-nats
if [ "${E2E_CHAOS:-1}" = 0 ]; then chaos=""; fi

status=0
run() { # run <want> <binary> <admin port> <db> [env...]
	local want=$1 bin=$2 admin=$3 db=$4
	shift 4
	local dsn="sqlite:$work/$want.db"
	if [ "$store" = redis ]; then dsn="redis://localhost:$redis_port/$db"; fi
	env BROKER_URL="$NATS_URL" STORE="$dsn" ADMIN_ADDR="127.0.0.1:$admin" LOG_LEVEL=warn "$@" \
		"$work/$bin" >"$work/scheduler-$want.log" 2>&1 &
	pid=$!
	for _ in $(seq 50); do curl -sf "http://127.0.0.1:$admin/readyz" >/dev/null && break; sleep 0.1; done
	echo "=== $want ($bin)"
	WANT=$want GATEWAY_URL="http://$gateway" ADMIN_URL="http://127.0.0.1:$admin" CHAOS_CONTAINER="$chaos" \
		OUT="$work/$want.json" "$work/transport" || status=$?
	kill "$pid"
	wait "$pid" 2>/dev/null || true
	pid=""
	grep -iE '"level":"error"' "$work/scheduler-$want.log" | head -5 || true
}

run nats "hydra-scheduler-$store" 18191 1 SCHEDULE_SOURCES=SCHEDULES
run http "hydra-scheduler-$store-http" 18192 2 GATEWAY_ADDR="$gateway" GATEWAY_INSECURE=1

echo
"$work/transport" compare "$work/nats.json" "$work/http.json"
exit $status
