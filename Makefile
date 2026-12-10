.PHONY: test race vet security image-security verify build docker-up docker-down docker-test migration-test cluster-test metrics-pusher-test otel-test logflare-test native-up native-down native-test native-db-test perf-go perf-native perf-cluster load-up load-down production-test production-soak production-soak-detached

GO_ENV = GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache
GOVULNCHECK_VERSION = v1.8.0

test:
	$(GO_ENV) go test ./...

race:
	$(GO_ENV) go test -race ./...

vet:
	$(GO_ENV) go vet ./...

security:
	$(GO_ENV) go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

image-security:
	docker compose build realtime
	trivy image --scanners vuln --exit-code 1 --severity UNKNOWN,LOW,MEDIUM,HIGH,CRITICAL go-realtime-realtime:latest

verify: test race vet security

build:
	$(GO_ENV) go build ./cmd/realtime

docker-up:
	docker compose up -d --build postgres realtime

docker-down:
	docker compose down -v --remove-orphans

docker-test:
	docker compose up -d --build postgres realtime
	docker compose --profile test run --rm --build test-runner

migration-test:
	docker compose up -d --build postgres realtime
	REALTIME_URL=http://localhost:14000 \
	ADMIN_DATABASE_URL='postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable' \
	TENANT_DATABASE_URL='postgres://supabase_admin:postgres@localhost:25432/go_realtime_native_schema_test?sslmode=disable' \
	TENANT_RUNTIME_DATABASE_URL='postgres://supabase_realtime_admin:postgres@localhost:25432/go_realtime_native_schema_test?sslmode=disable' \
	TENANT_DB_HOST=postgres \
	MIGRATION_DB_HOST=localhost MIGRATION_DB_PORT=25432 \
	$(GO_ENV) go run ./test/migration

cluster-test:
	docker compose up -d --build postgres realtime
	./scripts/test-cluster.sh

metrics-pusher-test:
	bash ./scripts/test-metrics-pusher.sh

otel-test:
	bash ./scripts/test-otel.sh

logflare-test:
	bash ./scripts/test-logflare.sh

native-up:
	docker compose -f compose.native.yml up -d postgres realtime

native-down:
	docker compose -f compose.native.yml down -v --remove-orphans

native-test:
	REALTIME_URL=http://localhost:14100 \
	REALTIME_WS_URL=ws://tenant-one.localhost:14100/socket/websocket \
	TENANT_DB_HOST=postgres \
	TENANT_DB_DSN='postgres://postgres:postgres@localhost:25532/postgres?sslmode=disable' \
	DASHBOARD_USER=test_user DASHBOARD_PASSWORD=test_password \
	$(GO_ENV) go run ./test/e2e

native-db-test:
	docker compose build realtime
	./scripts/test-native-db-compat.sh

perf-go:
	$(GO_ENV) go run ./test/perf -clients 20 -messages 2000 -payload-bytes 64 -timeout 30s

perf-native:
	REALTIME_WS_URL=ws://tenant-one.localhost:14100/socket/websocket \
	REALTIME_ADMIN_URL=http://localhost:14100 \
	PERF_PROVISION_TENANT=true \
	$(GO_ENV) go run ./test/perf -clients 20 -messages 2000 -payload-bytes 64 -timeout 30s

perf-cluster:
	./scripts/benchmark-cluster.sh -clients 20 -messages 2000 -payload-bytes 64 -timeout 45s

load-up:
	docker compose -f compose.load.yml up -d --build

load-down:
	docker compose -f compose.load.yml down -v --remove-orphans

production-test:
	bash ./scripts/test-production-readiness.sh

production-soak:
	SOAK_DURATION=$${SOAK_DURATION:-24h} bash ./scripts/start-production-soak.sh

production-soak-detached:
	SOAK_DURATION=$${SOAK_DURATION:-24h} bash ./scripts/start-production-soak-container.sh
