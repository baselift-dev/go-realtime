#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_dir"

run_id=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
result_dir=${RESULT_DIR:-artifacts/production-tests/$run_id}
mkdir -p "$result_dir"

go_env=(env GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache)
run_scenario() {
	local scenario=$1
	shift
	"${go_env[@]}" go run ./test/production -scenario "$scenario" -output "$result_dir/$scenario.json" "$@"
}

docker compose -f compose.load.yml up -d --build

run_scenario capacity -levels "${CAPACITY_LEVELS:-250,500,750,1000,1250,1300}" -messages "${CAPACITY_MESSAGES:-20}"
run_scenario mixed -duration "${MIXED_DURATION:-5m}"

# A small queue makes the slow-consumer failure mode deterministic without
# changing the production default used by the other scenarios.
LOAD_QUEUE_SIZE=${SLOW_QUEUE_SIZE:-64} docker compose -f compose.load.yml up -d --force-recreate realtime-a realtime-b
run_scenario slow

LOAD_QUEUE_SIZE=4096 docker compose -f compose.load.yml up -d --force-recreate realtime-a realtime-b
run_scenario reconnect
run_scenario cdc

echo "Production readiness scenarios passed; reports: $result_dir"
