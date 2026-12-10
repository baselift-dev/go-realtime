#!/usr/bin/env bash
set -euo pipefail

containers=(go-realtime-otel-receiver go-realtime-otel-server)
cleanup() {
	docker stop -t 5 "${containers[@]}" >/dev/null 2>&1 || true
	docker rm -f "${containers[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker compose up -d postgres >/dev/null
docker compose build realtime >/dev/null
docker compose --profile test build test-runner >/dev/null
docker run -d --name "${containers[0]}" --network go-realtime_default -p 18081:18081 \
	--entrypoint /usr/local/go/bin/go go-realtime-test-runner run ./test/otelreceiver >/dev/null

for attempt in $(seq 1 30); do
	if docker exec "${containers[0]}" wget -qO- http://localhost:18081/health >/dev/null 2>&1; then
		break
	fi
	if [[ "$attempt" == 30 ]]; then
		docker logs "${containers[0]}"
		exit 1
	fi
	sleep 1
done

docker run -d --name "${containers[1]}" --network go-realtime_default -p 14500:4000 \
	-e PORT=4000 \
	-e DB_HOST=postgres -e DB_PORT=5432 -e DB_USER=supabase_admin -e DB_PASSWORD=postgres -e DB_NAME=postgres -e DB_SCHEMA=_realtime \
	-e DB_IP_VERSION=ipv4 -e DB_ENC_KEY=1234567890123456 \
	-e API_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e METRICS_JWT_SECRET=super-secret-jwt-token-with-at-least-32-characters-long \
	-e REGION=local \
	-e OTEL_TRACES_EXPORTER=otlp -e OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
	-e OTEL_EXPORTER_OTLP_ENDPOINT=http://go-realtime-otel-receiver:18081 \
	-e 'OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer%20otel-secret,x-test=go-realtime' \
	-e OTEL_EXPORTER_OTLP_COMPRESSION=gzip -e OTEL_BSP_SCHEDULE_DELAY=100 -e OTEL_BSP_EXPORT_TIMEOUT=2000 \
	go-realtime-realtime >/dev/null

REALTIME_URL=http://localhost:14500 OTEL_RECEIVER_URL=http://localhost:18081 \
	GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache \
	go run ./test/otelprobe
