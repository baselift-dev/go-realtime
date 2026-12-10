#!/usr/bin/env bash
set -euo pipefail

container_name=go-realtime-native-db-test
cleanup() {
  docker stop "$container_name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker stop "$container_name" >/dev/null 2>&1 || true
docker run -d --rm \
  --name "$container_name" \
  --network native-realtime_default \
  -p 14200:4000 \
  -e PORT=4000 \
  -e DB_HOST=postgres \
  -e DB_PORT=5432 \
  -e DB_USER=supabase_admin \
  -e DB_PASSWORD=postgres \
  -e DB_NAME=postgres \
  -e DB_SCHEMA=_realtime \
  -e DB_MASTER_REGION=primary \
  -e DB_REPLICA_HOST=postgres \
  -e DB_POOL_SIZE=5 \
  -e DB_REPLICA_POOL_SIZE=1 \
  -e DB_ENC_KEY=1234567890123456 \
  -e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
  -e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
  -e DASHBOARD_AUTH=basic_auth \
  -e DASHBOARD_USER=test_user \
  -e DASHBOARD_PASSWORD=test_password \
  -e REGION=local \
  go-realtime-realtime >/dev/null

for attempt in $(seq 1 30); do
  if curl -fsS http://localhost:14200/healthcheck >/dev/null; then
    break
  fi
  if [[ "$attempt" == 30 ]]; then
    docker logs "$container_name"
    exit 1
  fi
  sleep 1
done

REALTIME_URL=http://localhost:14200 \
REALTIME_WS_URL=ws://tenant-one.localhost:14200/socket/websocket \
TENANT_DB_HOST=postgres \
TENANT_DB_DSN='postgres://postgres:postgres@localhost:25532/postgres?sslmode=disable' \
DASHBOARD_USER=test_user \
DASHBOARD_PASSWORD=test_password \
TEST_GO_OPERATIONS_MUTATION=true \
TEST_GO_CONTROL_REPLICA=true \
GOTOOLCHAIN=auto \
GOPATH=/tmp/go-realtime-gopath \
GOCACHE=/tmp/go-realtime-cache \
GOMODCACHE=/tmp/go-realtime-modcache \
go run ./test/e2e
