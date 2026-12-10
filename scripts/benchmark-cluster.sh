#!/usr/bin/env bash
set -euo pipefail

containers=(go-realtime-perf-a go-realtime-perf-b)
cleanup() {
	docker stop -t 5 "${containers[@]}" >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker compose up -d --build postgres realtime >/dev/null

common=(
	--network go-realtime_default
	-e PORT=4000
	-e DB_HOST=postgres
	-e DB_PORT=5432
	-e DB_USER=supabase_admin
	-e DB_PASSWORD=postgres
	-e DB_NAME=postgres
	-e DB_SCHEMA=_realtime
	-e DB_IP_VERSION=ipv4
	-e DB_MASTER_REGION=primary
	-e DB_REPLICA_HOST=postgres
	-e DB_POOL_SIZE=5
	-e DB_REPLICA_POOL_SIZE=1
	-e DB_ENC_KEY=1234567890123456
	-e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long
	-e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long
	-e REGION=local
	-e CLUSTER_ENABLED=true
	-e CLUSTER_HEARTBEAT_INTERVAL_MS=250
	-e CLUSTER_NODE_TIMEOUT_MS=1500
)

docker run -d --name "${containers[0]}" -p 14400:4000 "${common[@]}" go-realtime-realtime >/dev/null
docker run -d --name "${containers[1]}" -p 14401:4000 "${common[@]}" go-realtime-realtime >/dev/null

for port in 14400 14401; do
	for attempt in $(seq 1 30); do
		if curl -fsS "http://localhost:${port}/healthcheck" >/dev/null; then
			break
		fi
		if [[ "$attempt" == 30 ]]; then
			docker logs "${containers[0]}"
			docker logs "${containers[1]}"
			exit 1
		fi
		sleep 1
	done
done

REALTIME_WS_URLS='ws://tenant-one.localhost:14400/socket/websocket,ws://tenant-one.localhost:14401/socket/websocket' \
GOTOOLCHAIN=auto \
GOPATH=/tmp/go-realtime-gopath \
GOCACHE=/tmp/go-realtime-cache \
GOMODCACHE=/tmp/go-realtime-modcache \
go run ./test/perf "$@"
