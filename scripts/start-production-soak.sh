#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_dir"

duration=${SOAK_DURATION:-24h}
run_id=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
result_dir=${RESULT_DIR:-artifacts/production-tests/$run_id}
mkdir -p "$result_dir"

# Fault scenarios intentionally stop PostgreSQL. Recreate both Realtime nodes
# so a soak never inherits a cluster listener that exited during that outage.
docker compose -f compose.load.yml up -d --build --force-recreate realtime-a realtime-b

exec env GOTOOLCHAIN=auto \
	GOPATH=/tmp/go-realtime-gopath \
	GOCACHE=/tmp/go-realtime-cache \
	GOMODCACHE=/tmp/go-realtime-modcache \
	go run ./test/production \
	-scenario soak \
	-duration "$duration" \
	-output "$result_dir/soak.json"
