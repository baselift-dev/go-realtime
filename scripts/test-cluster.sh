#!/usr/bin/env bash
set -euo pipefail

containers=(go-realtime-cluster-a go-realtime-cluster-b)
cleanup() {
	docker stop -t 5 "${containers[@]}" >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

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
	-e DB_MASTER_REGION=region-a
	-e DB_REPLICA_HOST=postgres
	-e DB_POOL_SIZE=5
	-e DB_REPLICA_POOL_SIZE=1
	-e 'REGION_MAPPING={"local":"region-a"}'
	-e DB_ENC_KEY=1234567890123456
  -e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long
  -e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long
	-e DASHBOARD_AUTH=basic_auth
	-e DASHBOARD_USER=test_user
	-e DASHBOARD_PASSWORD=test_password
  -e CLUSTER_ENABLED=true
	-e CLUSTER_HEARTBEAT_INTERVAL_MS=250
	-e CLUSTER_NODE_TIMEOUT_MS=1500
	-e REBALANCE_CHECK_INTERVAL_IN_MS=1000
	-e RPC_TIMEOUT=3000
	-e METRICS_RPC_TIMEOUT_IN_MS=3000
)

docker create --name "${containers[0]}" -p 14300:4000 -e REGION=region-a "${common[@]}" go-realtime-realtime >/dev/null
docker run -d --name "${containers[1]}" -p 14301:4000 -e REGION=region-b "${common[@]}" go-realtime-realtime >/dev/null

for port in 14301; do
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

if ! GOTOOLCHAIN=auto \
  GOPATH=/tmp/go-realtime-gopath \
  GOCACHE=/tmp/go-realtime-cache \
  GOMODCACHE=/tmp/go-realtime-modcache \
  CLUSTER_DATABASE_URL='postgres://supabase_admin:postgres@localhost:25432/postgres?sslmode=disable' \
  TENANT_DATABASE_URL='postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable' \
  go run ./test/cluster; then
  docker logs "${containers[0]}" 2>&1 || true
  docker logs "${containers[1]}" 2>&1 || true
  exit 1
fi
