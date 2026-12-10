#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_dir"

duration=${SOAK_DURATION:-24h}
run_id=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
result_dir=${RESULT_DIR:-artifacts/production-tests/$run_id}
container_name=${SOAK_CONTAINER_NAME:-go-realtime-load-soak-$run_id}

if docker container inspect "$container_name" >/dev/null 2>&1; then
	echo "container already exists: $container_name" >&2
	exit 1
fi

mkdir -p "$result_dir"
host_args=(
	--add-host load-capacity.localhost:127.0.0.1
	--add-host load-hot.localhost:127.0.0.1
)
for index in $(seq 0 9); do
	printf -v padded_index '%02d' "$index"
	host_args+=(--add-host "load-low-$padded_index.localhost:127.0.0.1")
done

docker run -d --init \
	--name "$container_name" \
	--network host \
	--user "$(id -u):$(id -g)" \
	"${host_args[@]}" \
	-v "$repo_dir:/src" \
	-w /src \
	-e GOTOOLCHAIN=local \
	-e GOPATH=/tmp/go-realtime-gopath \
	-e GOCACHE=/tmp/go-realtime-cache \
	-e GOMODCACHE=/tmp/go-realtime-modcache \
	golang:1.26.8-alpine \
	sh -lc "/usr/local/go/bin/go run ./test/production -scenario soak -duration '$duration' -output '$result_dir/soak.json'"

echo "soak container: $container_name"
echo "result: $result_dir/soak.json"
echo "checkpoints: $result_dir/soak.json.checkpoints.jsonl"
echo "monitor: docker logs --tail 100 $container_name"
