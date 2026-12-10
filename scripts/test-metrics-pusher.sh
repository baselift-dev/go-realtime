#!/usr/bin/env bash
set -euo pipefail

containers=(go-realtime-metrics-receiver go-realtime-metrics-pusher)
cleanup() {
	docker stop -t 5 "${containers[@]}" >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker compose up -d --build postgres realtime >/dev/null
docker compose --profile test build test-runner >/dev/null
docker run -d --name "${containers[0]}" --network go-realtime_default \
	--entrypoint /usr/local/go/bin/go go-realtime-test-runner run ./test/metricspusherreceiver >/dev/null

for attempt in $(seq 1 30); do
	if docker exec "${containers[0]}" wget -qO- http://localhost:18080/health >/dev/null 2>&1; then
		break
	fi
	if [[ "$attempt" == 30 ]]; then
		docker logs "${containers[0]}"
		exit 1
	fi
	sleep 1
done

docker run -d --name "${containers[1]}" --network go-realtime_default \
	-e PORT=4000 \
	-e DB_HOST=postgres -e DB_PORT=5432 -e DB_USER=supabase_admin -e DB_PASSWORD=postgres -e DB_NAME=postgres -e DB_SCHEMA=_realtime \
	-e DB_IP_VERSION=ipv4 -e DB_ENC_KEY=1234567890123456 \
	-e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e REGION=local \
	-e METRICS_PUSHER_ENABLED=true \
	-e METRICS_PUSHER_URL=http://go-realtime-metrics-receiver:18080/push \
	-e METRICS_PUSHER_USER=realtime -e METRICS_PUSHER_AUTH=docker-secret \
	-e METRICS_PUSHER_COMPRESS=true -e METRICS_PUSHER_EXTRA_LABELS=region=local,cluster=docker \
	-e METRICS_PUSHER_INTERVAL_MS=250 -e METRICS_PUSHER_TIMEOUT_MS=2000 \
	go-realtime-realtime >/dev/null

for attempt in $(seq 1 30); do
	if result=$(docker exec "${containers[0]}" wget -qO- http://localhost:18080/ready 2>/dev/null); then
		echo "METRICS PUSHER E2E PASS: ${result}"
		exit 0
	fi
	if [[ "$attempt" == 30 ]]; then
		docker logs "${containers[0]}"
		docker logs "${containers[1]}"
		exit 1
	fi
	sleep 1
done
