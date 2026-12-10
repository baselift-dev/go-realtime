#!/usr/bin/env bash
set -euo pipefail

containers=(go-realtime-logflare-receiver go-realtime-logflare-server)
cleanup() {
	docker stop -t 5 "${containers[@]}" >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker compose up -d postgres >/dev/null
docker compose build realtime >/dev/null
docker compose --profile test build test-runner >/dev/null
docker run -d --name "${containers[0]}" --network go-realtime_default -p 18082:18082 \
	--entrypoint /usr/local/go/bin/go go-realtime-test-runner run ./test/logflarereceiver >/dev/null

for attempt in $(seq 1 30); do
	if docker exec "${containers[0]}" wget -qO- http://localhost:18082/health >/dev/null 2>&1; then
		break
	fi
	if [[ "$attempt" == 30 ]]; then
		docker logs "${containers[0]}"
		exit 1
	fi
	sleep 1
done

docker run -d --name "${containers[1]}" --network go-realtime_default -p 14501:4000 \
	-e PORT=4000 \
	-e DB_HOST=postgres -e DB_PORT=5432 -e DB_USER=supabase_admin -e DB_PASSWORD=postgres -e DB_NAME=postgres -e DB_SCHEMA=_realtime \
	-e DB_IP_VERSION=ipv4 -e DB_ENC_KEY=1234567890123456 \
	-e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e REGION=local -e LOG_LEVEL=info -e LOGS_ENGINE=logflare \
	-e LOGFLARE_LOGGER_BACKEND_URL=http://go-realtime-logflare-receiver:18082 \
	-e LOGFLARE_API_KEY=logflare-secret -e LOGFLARE_SOURCE_ID=source-id \
	go-realtime-realtime >/dev/null

GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache \
	go run ./test/logflareprobe

for attempt in $(seq 1 45); do
	curl -fsS http://localhost:14501/healthcheck >/dev/null 2>&1 || true
	if result=$(curl -fsS http://localhost:18082/ready 2>/dev/null); then
		echo "LOGFLARE E2E PASS: ${result}"
		exit 0
	fi
	if [[ "$attempt" == 45 ]]; then
		docker logs "${containers[0]}"
		docker logs "${containers[1]}"
		exit 1
	fi
	sleep 1
done
