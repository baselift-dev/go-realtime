# Go Realtime

[简体中文](README.zh-CN.md)

Go Realtime is a compatibility-oriented Go rewrite of [Supabase Realtime](https://github.com/supabase/realtime). It is intended to let existing Supabase Realtime clients use the tenant API, Phoenix transports, Broadcast, Presence, PostgreSQL Changes, database Broadcast, and replay workflows without application changes, while providing a smaller Go runtime.

The compatibility baseline is deliberately pinned:

- source: [supabase/realtime](https://github.com/supabase/realtime), commit `c0fd939282bfe5a810d2c107957b9d2947315b5d`, tag `v2.111.1`;
- runtime: `supabase/realtime:v2.111.1`;
- image digest: `sha256:5bfaaf0dc0557f5f47207fd28f8b97db142bb9352dd858233b6e5e78c1009ff5`.

This is a strong client-protocol compatibility build for that baseline, not an unconditional replacement for every native operational deployment. The exact evidence and remaining differences are in [Compatibility](docs/COMPATIBILITY.md).

## Background and scope

Supabase Realtime combines a public Phoenix protocol, tenant administration, PostgreSQL logical replication and RLS, distributed channel coordination, database migrations, and a large BEAM/Phoenix operations surface. A credible rewrite therefore needs more than matching a WebSocket demo. This project treats the following as separate contracts:

1. HTTP routes and response behavior;
2. Phoenix V1/V2 text and binary framing;
3. tenant/JWT/JWKS authorization and limits;
4. Broadcast, Presence, PostgreSQL Changes, RLS, and replay semantics;
5. control- and tenant-database schemas and migrations;
6. multi-node delivery, failure recovery, and resource coordination; and
7. metrics, lifecycle, and deployment behavior.

Compatibility is claimed only where there is executable evidence against the pinned native image or source-derived schema.

## Current implementation

The following paths are implemented and tested:

- host-based multi-tenancy, native-shaped `_realtime.tenants` / `_realtime.extensions` storage, master-region-aware control read replicas, and encrypted master-region control-write RPC;
- native AES-128-ECB/PKCS#7 secret representation;
- tenant Admin CRUD, reload, shutdown, exact six-field idle/active health, ping, OpenAPI, Swagger UI, and strictly Bearer-authenticated metrics;
- native operational URLs for home, status, Inspector, tenant/feature-flag administration and dashboard diagnostics, including a read-only SQL Inspector, masked tenant/migration/node/process pages, Basic Auth, Cloudflare ZTA verification, CSRF protection and the native dashboard redirect;
- HMAC and JWK-backed tenant JWTs, admin secret rotation/blocklists, access-token refresh, private-read revocation, channel token-expiry timers, and `JWT_CLAIM_VALIDATORS`;
- Phoenix V1/V2 JSON WebSocket, V2 binary frames, heartbeat, join/leave, and Phoenix long-poll;
- public/private WebSocket and HTTP Broadcast, `ack`/`self`, binary user Broadcast, CORS, size/rate validation, atomic batch validation, and native single-Broadcast RLS/error classification;
- Presence state, track/update/untrack, diffs, private-channel RLS, client limits, cross-node recovery, and crashed-node cleanup;
- PostgreSQL Changes over real logical replication, typed filters, selected columns, multiple subscription IDs, column privileges, JWT-claims RLS, schema/publication evolution, oversized-record 413 behavior, replica identities, bounded large-transaction chunking, independent database-event admission, and INSERT/UPDATE/DELETE payloads, with native-compatible TRUNCATE suppression;
- JSON and binary database Broadcast through `realtime.send` / `realtime.send_binary`, including native partitioned tables, canonical PostgreSQL JSON text, message-ID metadata, private replay, live/replay de-duplication, and payload/rate admission;
- a source-derived `v2.111.1` final tenant schema, all 76 baseline migration versions, the feature-gated `supabase_realtime_admin` migration, daily partitions, grants, functions, indexes, RLS, publication, and bounded janitor maintenance;
- Go-to-Go distributed Broadcast, Presence, long-poll routing, global connection/rate coordination, native-default/custom tenant-region CDC placement, durable failover and periodic rebalancing through PostgreSQL; and
- native core channel metric names, all-node/region collection, configurable authenticated/compressed metrics push, inactive-tenant label cleanup, request-ID propagation, plus Go/process and HTTP diagnostics.

The same black-box suite passes against the Go container, the pinned native container, and the Go binary connected to a database migrated by the pinned native instance. A two-node Go fault test verifies encrypted non-master writes, places CDC in the mapped region, kills that owner, verifies survivor delivery, then restarts the preferred region and verifies rebalancing.

## Architecture

```text
Supabase client / HTTP caller
              |
              v
       Go HTTP + Phoenix transport
          |        |         |
          |        |         +-- local channel hub
          |        +------------ JWT/JWKS, RLS, limits
          +--------------------- tenant Admin API
              |                         |
              v                         v
    control PostgreSQL             tenant PostgreSQL
    _realtime tenants              realtime.messages
    cluster bus/leases             native v2.111.1 schema
    Presence membership            pgoutput CDC slot
              ^                         |
              +---- Go node coordination+
```

Tenant identity is the first hostname label, for example `tenant-one.localhost`. Single-node mode keeps the fast path in memory. With `CLUSTER_ENABLED=true`, Go nodes use the control PostgreSQL database for membership, Presence, global reservations, and event coordination. Ordinary cross-node Broadcast is queued and batch-notified; CDC, Presence, and long-poll RPC use synchronous paths.

## Compatibility summary

| Area | Current status | Important boundary |
|---|---|---|
| Phoenix client protocol | Differentially verified | V1/V2 WebSocket and long-poll plus V2 binary pass the shared suite. V1 output/ref shape, empty long-poll timeout, V1/V2 leave, duplicate joins, malformed text and exhaustive truncated-header/field-overrun/server-only-type survival for supported inbound binary layouts, JWT/replay errors and topic-scoped invalid-refresh shutdown are covered; valid maximum-length and close-code variants remain non-exhaustive. |
| Broadcast and Presence | Differentially verified; two-node Go verified | Private authorization includes native-shaped capacity, unavailable-database and queue-exhaustion failures. The Go cluster protocol is not interoperable with native Erlang nodes. Presence uses PostgreSQL membership rather than Phoenix Tracker CRDT internals. |
| PostgreSQL Changes / RLS | Differentially verified | Go streams `pgoutput`; native polls temporary `wal2json` slots. Public payload behavior is aligned, internals and telemetry differ. |
| Tenant Admin API | Differentially verified for core CRUD/lifecycle | Every validation error body and feature-flag combination is not exhaustively matched. |
| Tenant DB schema | Verified for the pinned baseline | Fresh install records 76 baseline versions; global or tenant `use_supabase_realtime_admin=true` applies and records the optional 77th migration. Unknown/newer/incomplete native schemas are inspect-only and rejected. |
| Native database reuse | Differentially verified on the fixture | This is not proof that arbitrary historical/future schemas can be upgraded or rolled back. |
| OpenAPI and metrics | Core contract and Go-cluster collection verified | OpenAPI is the pinned native document. Core metrics, all-node/region collection, metrics push and tenant billing-log aggregates work; BEAM/Phoenix/gen_rpc metrics and full native cardinality remain different. |
| Operational UI/integrations | Functional Go replacement; routes and local integration contracts verified | Home/status/Inspector/Admin URLs, read-only SQL Inspector, masked diagnostics, Basic Auth, Cloudflare ZTA verification, OTLP tracing and native-protocol Logflare batches work. The HTML/LiveView wire protocol and BEAM internals are not cloned; ZTA, OTLP and Logflare use mock providers rather than production services. |
| Configuration | Compatible subset | Client/database/security/limits/janitor/metrics-pusher, control primary/replica and RPC, CDC region mapping/rebalance, Dashboard Basic Auth and `CF_TEAM_DOMAIN` ZTA settings are covered. BEAM, libcluster, gen_rpc sockets and provider-specific variables do not map one-for-one. |

See [the complete matrix](docs/COMPATIBILITY.md) before planning a cutover.

## Quick start

Requirements: Docker with Compose. A direct build requires Go 1.26.8 and PostgreSQL with `wal_level=logical`.

```bash
docker compose up -d --build postgres realtime
docker compose --profile test run --rm --build test-runner
```

Default development endpoints:

- Go Realtime: `http://localhost:14000`
- tenant WebSocket: `ws://tenant-one.localhost:14000/socket/websocket`
- tenant long-poll: `http://tenant-one.localhost:14000/socket/longpoll`
- PostgreSQL: `localhost:25432`

The E2E runner creates or updates the `tenant-one` development tenant and creates test tables. Never point it at a production database.

## Verification

Run local static and concurrency gates:

```bash
make verify
```

Run the Go Docker contract, the same contract against native, the native-database reuse test, migration test, and two-node failure test:

```bash
make docker-test
make native-up
make native-test
make native-db-test
make migration-test
make cluster-test
make metrics-pusher-test
make otel-test
make logflare-test
```

The current gates pass on 2026-09-13. `make verify` includes tests, the race detector, vet and a pinned `govulncheck`; the final source graph has no known reachable vulnerabilities in the current vulnerability database. The shared suite covers request-ID precedence, strict Admin/metrics Bearer auth, exact idle/active tenant health, operational URLs/Basic Auth/dashboard redirect, OpenAPI/core metrics, HS/RS/ES/Ed25519 JWT/JWK behavior plus the pinned runtime's Ed448 rejection, V1/V2 WebSocket and long-poll including CORS/error survival, token expiration and refresh revocation, protocol/channel lifecycle and malformed binary survival, binary Broadcast, authenticated/anon private-channel RLS, revoked grants, exact query-canceled/missing-partition/unavailable-database/connect-rate failures, tenant database capacity HTTP/WS errors, real `db_pool=1` authorization queue exhaustion, its follow-on rolling 30-second error-window rejection and recovery, and denied-write replies, Presence, HTTP and database Broadcast payload/rate admission, replay, typed CDC filters, selected columns, multiple IDs, claims RLS, oversized-record 413, TRUNCATE suppression, unchanged TOAST, schema/publication evolution, replica identities, a 40-row transaction chunked under `poll_max_changes=25`, and independent PostgreSQL Changes admission. Go-only gates additionally cover a real labelled control read-replica connection with pool size one; encrypted tenant/feature-flag writes that fail closed without a master; mapped CDC placement, crash failover and preferred-region rebalancing; read-only/masked SQL diagnostics; Cloudflare ZTA with expired-token rejection and a mock provider; CSRF and persistent feature flags; optional Admin migration selection; all-node/region metrics; authenticated/gzipped metrics push; OTLP compression, headers, propagation and span attributes; and native-protocol Logflare plus billing aggregates.

## Performance snapshot

Seven sequential loopback runs were measured for each 20-client scenario and three fresh runs for each two-client scenario on the same 8-vCPU development host. The table contains per-metric medians, and every sample delivered all expected messages.

| Scenario | Runtime | Delivery/s | Join | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|---:|
| 2 clients, 5,000 messages | Go single node | 29,025 | 31.51 ms | 46.42 ms | 73.26 ms | 75.88 ms |
| 2 clients, 5,000 messages | Native single node | 21,142 | 12.91 ms | 73.33 ms | 122.46 ms | 125.10 ms |
| 20 clients, 2,000 messages / 38,000 deliveries | Go single node | 94,348 | 80.64 ms | 133.03 ms | 265.12 ms | 307.78 ms |
| Same 20-client workload | Native single node | 83,684 | 107.07 ms | 194.18 ms | 340.83 ms | 351.54 ms |
| Same 20-client workload | Go, two nodes | 89,215 | 203.94 ms | 172.04 ms | 292.39 ms | 348.18 ms |

In these samples, Go single-node delivery throughput was 37.3% higher at two clients and 12.7% higher at 20 clients. At two clients, Go p50/p95/p99 were 36.7%/40.2%/39.3% lower, while sequential join was 144.1% higher. At 20 clients, Go p50/p95/p99 were 31.5%/22.2%/12.4% lower, while join was 24.7% lower. Two-node Go delivered 5.4% less than Go single-node and had 29.3%/10.3%/13.1% higher p50/p95/p99, while sequential join was 152.9% higher. Join is especially noisy and only measures sequential public-channel connection/join. None of these short-burst ratios is a capacity claim.

The measured image was 36,595,438 bytes versus 347,983,451 bytes for native. The median of three post-restart idle `docker stats` points was 5.562 MiB/13 PIDs for Go and 198.6 MiB/40 PIDs for native; the Go sample includes a one-connection control read-replica pool. These are development-host burst and point samples, not capacity or SLO evidence. See [Performance](docs/PERFORMANCE.md) for raw runs, methodology, and limits.

## Full-stack parity and 10-hour soak against Realtime v2.111.1 (2026-11)

**Setup.** Two Docker Compose stacks on one shared 16 vCPU / 30 GiB host served the same two projects behind the same gateway routes (`/p/<project>/{auth,rest,storage,realtime,functions}/v1`): one built from the Go components, one from the upstream images (GoTrue v2.189.0, PostgREST v12.2.3, storage-api 1.73.0, Realtime v2.111.1, edge-runtime v1.76.2; one process per project where upstream is single-tenant). Both used the same PostgreSQL image (supabase/postgres 17.6.1), the same tenant bootstrap and fixtures and the same per-project JWT secrets. A functional suite of 331 checks per project (supabase-js 2.108, raw HTTP and WebSocket, the AWS S3 SDK, TUS 1.0.0) ran before, every 30 minutes during and after a 10-hour soak; every check records an observation (status codes, error codes, response shapes) that is compared between the stacks. The soak drove identical closed-loop traffic into both stacks (about 340 operations/s and 12.2 million operations per stack: REST CRUD and RPC, Storage upload/download/signed URL/remove, a function calling back into REST, Realtime change events and broadcasts, and a loop over the remaining API surface every ~10 s). Latencies below are client-side through the gateway, p50 unless stated, both projects combined.

**Functional.** 24 Realtime checks per project: protocol 1.0.0 join and heartbeat over a raw socket, protocol 2.0.0 array frames, refusal without an API key, broadcast with acknowledgement, `self`, event filtering and 100 KiB payloads, presence track/sync/join/leave and the 5-calls-per-30-s client limit, `postgres_changes` INSERT/UPDATE/DELETE with the `eq`/`neq`/`gt`/`gte`/`lt`/`lte`/`in` filters and several bindings on one channel, RLS hiding other users' rows, a table outside the publication, private channels (owner joins, other user and anon refused; broadcast and presence between authorised users), `realtime.send` and `realtime.broadcast_changes` from the database, the HTTP broadcast API (incl. supabase-js `send()` without a subscription, invalid body, missing credentials, private topics), a channel surviving `setAuth` with a new token, and the tenant admin API. All 24 pass and every observation is identical to upstream. Upstream fails the two database-broadcast checks for the second tenant when both tenant databases live in one PostgreSQL instance (its replication slot name, `supabase_realtime_messages_replication_slot_` plus a per-node suffix, is the same for every tenant on the node, so the second tenant's stream fails with `replication_slot_in_use`); this implementation uses one durable slot per tenant and passes on both.

**Performance.** 1,187,733 change events (3 subscribers per project), 71,982 broadcast ticks, 4,426 passes over private and HTTP broadcasts and 1,475 presence rounds in 10 hours (upstream stack: 6,200 and 2,066):

| Metric | go-realtime | Realtime v2.111.1 |
|---|---:|---:|
| Change event, commit to delivery, p50 (every hour) | 2.0 ms | 182–188 ms |
| … p95 | 5.0 ms | 513–518 ms |
| … worst-minute p99 | 18 ms | 555 ms |
| Events arriving before the insert's HTTP response | 0.17% | ~0% |
| Broadcast tick, p50 / p95 | 1 / 1–2 ms | 1 / 2 ms |
| Private-channel broadcast, p50 | 0.56 ms | 0.73 ms |
| HTTP broadcast API to a subscriber, p50 | 2.2 ms | 2.8 ms |
| Presence track → join seen, p50 | 2.0 ms | 1.9 ms |
| INSERT / UPDATE / DELETE on a second table incl. the REST call, p50 | 6.1 / 5.9 / 5.0 ms | 193 / 199 / 205 ms |
| CPU (one core = 100%) | 8.2% | 4.1% |
| Memory | 41 → 44 MiB | 226 → 239 MiB |

Upstream's change-event latency is its design (100 ms polling of a temporary wal2json slot); this implementation streams pgoutput from a durable slot. Over the 10 hours: 0 missing events, 0 stream resets, 0 rate-limited events, slot lag at most 0.2 MB, 2,345 visibility re-checks (777 of them the narrow window in which the commit became visible after decoding), all resolved by the retry, process RSS 42 → 40 MiB and 59 goroutines throughout.

## Production readiness status

The local two-node gates pass. Two earlier 24-hour runs exposed sparse CDC delivery gaps even though their resource-stability gates passed. CDC delivery acknowledgement now propagates subscriber authorization/filter failures back to the logical-replication owner and to the durable cluster bus: the owner retains WAL for replay, and a remote event enters the de-duplication set only after its handler succeeds. Fixed-cardinality stage metrics distinguish decoded, relayed, authorized, rate-limited, enqueued, and failed changes. Those metrics then localized one remaining owner-side visibility race; only rows initially hidden by the immediate RLS lookup are now rechecked twice with fresh READ COMMITTED statement snapshots, while PostgreSQL still evaluates the same tenant policy on every attempt.

The final post-RLS regression repeatedly terminated tenant authorization sessions while combining a 2,000-row transaction, continuous writes, leader kill/restart, and a PostgreSQL outage. It delivered 3,119/3,119 committed IDs with zero missing and 154 expected at-least-once duplicates. Its five-minute normal mixed run delivered 1,492/1,492 IDs to both subscribers with zero missing, duplicates, or operation errors; empty-volume concurrent startup, Docker cluster, and shared E2E gates also passed. The final clean 24-hour exact-ID run then delivered 86,400/86,400 unique CDC IDs to each of two subscribers with zero missing/duplicates, zero operation errors, and no stability violations. Production-like TLS/ingress and SLO testing remain required before production approval. See the [production readiness report](docs/PRODUCTION_READINESS.md) for evidence and boundaries.

## Configuration

Required variables:

| Variable | Purpose |
|---|---|
| `DATABASE_URL` or `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | Control PostgreSQL |
| `DB_SCHEMA` | Control schema; default `_realtime` |
| `DB_ENC_KEY` | Optional 16-byte native-compatible encryption key |
| `API_JWT_SECRET` | Admin API secret; `API_JWT_SECRET_NEXT` supports rotation |
| `METRICS_JWT_SECRET` | Metrics endpoint secret |

Control-database settings also support native `DB_SSL`, `DB_SSL_CA_CERT`, `DB_IP_VERSION=ipv4|ipv6`, `DB_AFTER_CONNECT_QUERY`, `DB_POOL_SIZE`, `DB_REPLICA_POOL_SIZE`, `DB_MASTER_REGION`, the main `DB_REPLICA_HOST`, and legacy regional `DB_HOST_REPLICA_FRA|IAD|SIN|SJC`; `DB_SSLMODE` remains a pgx override. Outside the master region, tenant/feature-flag/SQL-Inspector reads use the replica pool with `application_name=supabase_mt_realtime_ro`. With clustering enabled, tenant, feature-flag and migration-count writes use `RPC_TIMEOUT` (default 30 seconds) and target one live master-region node; credentials in the PostgreSQL bus are AES-GCM encrypted with a key derived from `DB_ENC_KEY`, or the shared Admin secret when it is unset. Docker verifies replica routing and fail-closed master selection. A standalone node still writes directly to primary.

Security and protocol settings include `API_TOKEN_BLOCKLIST`, `METRICS_TOKEN_BLOCKLIST`, `JWT_CLAIM_VALIDATORS`, `MAX_HEADER_LENGTH` (default 4096), `MAX_CONNECTIONS` (default 1000), `WEBSOCKET_MAX_FRAME_SIZE`, `WEBSOCKET_HEARTBEAT_TIMEOUT_MS`, `WEBSOCKET_OUTGOING_QUEUE_SIZE`, and `SHUTDOWN_TIMEOUT_MS`.

Dashboard settings are `DASHBOARD_AUTH=basic_auth`, `DASHBOARD_USER`, and `DASHBOARD_PASSWORD`. Like native, omitted Basic Auth credentials are randomly generated at startup. `DASHBOARD_AUTH=zta` requires `CF_TEAM_DOMAIN`; Go verifies the team issuer and cached certs, handles service tokens directly, and resolves user tokens through Cloudflare's identity endpoint. This path has mock-provider unit evidence but has not been tested with a live Cloudflare tenant.

Tenant defaults include `TENANT_MAX_CONCURRENT_USERS`, `TENANT_MAX_EVENTS_PER_SECOND`, `TENANT_MAX_PRESENCE_EVENTS_PER_SECOND`, `TENANT_MAX_PAYLOAD_SIZE_IN_KB`, `TENANT_MAX_BYTES_PER_SECOND`, `TENANT_MAX_CHANNELS_PER_CLIENT`, `TENANT_MAX_JOINS_PER_SECOND`, `CLIENT_PRESENCE_MAX_CALLS`, and `CLIENT_PRESENCE_WINDOW_MS`.

Cluster settings are `CLUSTER_ENABLED`, `CLUSTER_HEARTBEAT_INTERVAL_MS`, `CLUSTER_NODE_TIMEOUT_MS`, `RPC_TIMEOUT`, `METRICS_RPC_TIMEOUT_IN_MS`, `REGION_MAPPING`, and `REBALANCE_CHECK_INTERVAL_IN_MS` (native default 10 minutes). All Go nodes must share the same control database/schema and RPC encryption material. Without `REGION_MAPPING`, the pinned native AWS-to-Realtime region table is used; an explicit JSON object replaces it. `/metrics` aggregates live Go nodes and `/metrics/{region}` selects nodes by heartbeat region, but this is a Go-only cluster and cannot join the native Erlang cluster.

Metrics push settings are `METRICS_PUSHER_ENABLED`, `METRICS_PUSHER_URL`, `METRICS_PUSHER_USER`, `METRICS_PUSHER_AUTH`, `METRICS_PUSHER_COMPRESS`, `METRICS_PUSHER_EXTRA_LABELS`, `METRICS_PUSHER_INTERVAL_MS`, and `METRICS_PUSHER_TIMEOUT_MS`. Like native, each interval sends separate global and tenant Prometheus text bodies; Basic Auth, gzip and repeated `extra_label` query parameters are optional/configurable. `METRICS_CLEANER_SCHEDULE_TIMER_IN_MS` controls inactive-tenant metric cleanup scheduling; labels are removed after ten minutes without a local or live-cluster connection.

Logging settings are `LOG_LEVEL`, `LOGS_ENGINE=logflare`, `LOGFLARE_LOGGER_BACKEND_URL`, `LOGFLARE_API_KEY`, and `LOGFLARE_SOURCE_ID`. Logflare mode uses the pinned native backend's `/logs/elixir/logger`, `x-api-key`, `application/bert` and External Term/BERT batch contract, with a 50-record/one-second batch, bounded 10,000-record queue and network/5xx retries. Five-second tenant connection/event aggregates are emitted with the native `Billing metrics: ...` message names. The default logger writes structured JSON locally.

Tracing uses the standard `OTEL_TRACES_EXPORTER` switch and defaults to no exporter, like native. `otlp` supports `http/protobuf` and `grpc`; `console` is also available. Standard OTLP endpoint/header/compression variables, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, W3C trace/baggage propagation, common `OTEL_TRACES_SAMPLER` values and `OTEL_BSP_*` batch settings are wired. HTTP spans carry route, `request_id`, and resolved `external_id` attributes.

Janitor settings are `RUN_JANITOR`, `JANITOR_RUN_AFTER_IN_MS`, `JANITOR_SCHEDULE_TIMER_IN_MS`, `JANITOR_SCHEDULE_RANDOMIZE`, and `JANITOR_MAX_CHILDREN`.

Tenant PostgreSQL details use native-style `postgres_cdc_rls` extension settings. `db_user_realtime` / `db_pass_realtime` are preferred for tenant queries and logical replication; `db_user` / `db_password` manage schemas and publications. `db_pool`, `subs_pool_size` and `db_queue_target` control authorization capacity and checkout timing. Both `ssl_enforced` and the legacy `ssl` flag are accepted.

## Public routes

- `GET /healthcheck`
- `GET /api/ping`
- `GET|POST /api/tenants`
- `GET|PUT|PATCH|DELETE /api/tenants/{tenant_id}`
- `POST /api/tenants/{tenant_id}/reload`
- `POST /api/tenants/{tenant_id}/shutdown`
- `GET /api/tenants/{tenant_id}/health`
- `POST /api/broadcast`
- `POST /api/broadcast/{topic}/events/{event}`
- `GET /socket/websocket`
- `GET|POST|OPTIONS /socket/longpoll`
- `GET /metrics` and `GET /metrics/{region}`
- `GET /api/openapi`
- `GET /swaggerui/`
- `GET /`, `/status`, `/inspector`, and `/inspector/new`
- `GET /admin/tenants` and `GET|POST /admin/feature-flags` with Dashboard Basic Auth
- `GET /admin/dashboard` (redirects to `/admin/dashboard/home`) and diagnostic subpages

## Database safety

- A fresh tenant database receives the pinned final schema and 76 baseline migration-version rows. Enabling the global `use_supabase_realtime_admin` flag, or its tenant boolean override, applies the source-derived optional migration as version 77.
- Schema installation uses `db_user`; runtime queries, legacy-schema maintenance, and rolling partition maintenance use `db_user_realtime`. A database with the exact 76- or 77-version native set can be reused.
- A legacy Go schema remains usable without falsely claiming native migration completion.
- Unknown, newer, or incomplete native schemas are rejected without mutation.
- Never assume a database touched by this service can be switched to an older native image. Rehearse upgrade and rollback against a clone and retain a physical backup.
- Go uses the native-named `supabase_realtime_messages_publication` for database Broadcast and a separate durable `{configured_slot}_go` `pgoutput` slot for elected CDC/Broadcast streaming and failover. The slot is advanced when the first subscriber arrives after an idle period and, best-effort, when the last cluster subscriber leaves. Monitor slot lag and WAL retention.
- CDC prioritizes no-loss replay across leader failure. A crash after a committed transaction is delivered but before its LSN is durably acknowledged can redeliver that transaction, so consumers must tolerate duplicate change events.

## Known production boundaries

- The Go cluster bus is PostgreSQL-backed and is not compatible with native Phoenix PubSub/gen_rpc clustering.
- Ordinary clustered Broadcast is best-effort through a bounded 65,536-event queue and batches of up to 256. A node crash after enqueue and before database notification can lose those queued broadcasts, consistent with an ephemeral PubSub contract.
- Single-node event/Presence/database-change admission uses native-style five-second rolling buckets. Cluster-wide rate limiting uses bounded leases over five-second fixed buckets; it cannot exceed the configured limit, but the boundary shape is not identical to native's rolling average and unused leases may conservatively reject capacity.
- Direct authorization checkout exhaustion, its exact HTTP/WS errors, the follow-on rolling 30-second authorization-error short circuit, and recovery after the window expires match the pinned native runtime in shared fault tests. The native three-error/five-second failed-connect limiter, exact HTTP/WS responses and recovery are also differentially verified.
- Distributed Presence uses heartbeat-backed membership, not Phoenix Tracker's CRDT implementation; network-partition convergence semantics are different.
- CDC uses streaming `pgoutput` plus Go-side authorization queries, while native `v2.111.1` uses temporary `wal2json` polling and database-side subscription machinery for PostgreSQL Changes. Go bounds transaction buffering by `poll_max_changes` (default 100) and an approximate 16 MiB encoded ceiling, can emit chunks before commit, and acknowledges only the commit LSN; a disconnect can therefore replay an already emitted chunk. Public test payloads match, but exact max-record accounting, batching, operations and metrics are not identical.
- The pinned OpenAPI document can drift from later native releases. Swagger UI loads its assets from a CDN.
- The native operational URL set has functional Go pages, including a browser Inspector, persistent feature flags, a read-only SQL Inspector, masked tenant/migration/node/process diagnostics and Cloudflare ZTA verification. Control replica/write routing and tenant CDC placement/failover/rebalancing are implemented over the Go PostgreSQL bus. OTLP tracing, native BERT Logflare batches and billing aggregate logs pass Docker mock-provider gates. Unlike native gen_rpc and load-aware node selection, Go uses encrypted bus RPC and deterministic per-tenant selection; real provider topology convergence, long network partitions, live Cloudflare/OTLP/Logflare services, exact Phoenix LiveView UI, BEAM internals and full PromEx cardinality remain unverified or different. The pinned source has a dormant per-tenant/channel log-throttle primitive with no active throttle-option call site; Go omits that internal primitive.
- Error/status behavior is differentially covered for the main paths and selected exact malformed-frame, topic, JWT-claim/signature/expiry, replay, duplicate-join, normal-leave and refresh-shutdown cases, not every malformed input or database failure.
- Local production-shaped capacity, mixed-load, slow-consumer, reconnect-storm, CDC-fault, owned-state-rebuild, notification-gap, and post-fix 24-hour exact-ID soak gates have completed. The final soak delivered 86,400/86,400 unique CDC IDs to each of two subscribers with zero missing/duplicates and no stability violations. These development-host results are not production capacity or SLO evidence; production-like TLS/ingress validation remains required.

## Documentation

- [Rewrite plan](REWRITE_PLAN.md)
- [Compatibility matrix](docs/COMPATIBILITY.md)
- [Performance methodology and results](docs/PERFORMANCE.md)
- [Security review](docs/SECURITY.md)
- [Production readiness test report](docs/PRODUCTION_READINESS.md)
- [中文兼容性矩阵](docs/COMPATIBILITY.zh-CN.md)
- [中文性能报告](docs/PERFORMANCE.zh-CN.md)
- [中文安全审查](docs/SECURITY.zh-CN.md)
