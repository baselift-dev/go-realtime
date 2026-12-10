# Supabase Realtime Go rewrite plan

[中文](REWRITE_PLAN.zh-CN.md) · [README](README.md) · [Compatibility](docs/COMPATIBILITY.md) · [Performance](docs/PERFORMANCE.md)

Reference contract: Supabase Realtime `v2.111.1`, commit `c0fd939282bfe5a810d2c107957b9d2947315b5d`.

## Goal

Provide a Go service that existing Supabase Realtime clients and tenant-control workflows can use without application changes, and verify it against a pinned native Docker deployment. Compatibility is evaluated separately for public protocols, authorization/RLS, databases/migrations, distributed behavior, operations, errors, and performance.

## Phase status

| Phase | Status | Exit evidence |
|---|---|---|
| 1. Pin and inventory the native contract | Complete | Source/image/digest pinned; public router, Phoenix serializers, tenant model, metrics and migration catalog inspected. |
| 2. Control plane and multi-tenancy | Complete for baseline core | Native-shaped control rows, compatible encryption, Admin CRUD/lifecycle, Host routing, cache invalidation, auth rotation/blocklists, control read-replica routing/pool sizing, and encrypted master-region writes. Shared E2E, native-DB reuse and two-region Docker RPC pass. |
| 3. Phoenix transports and Broadcast | Complete for tested client contract | V1/V2 WebSocket, binary types, heartbeat, join/leave, token expiry/refresh revocation, fastlane refs, long-poll, HTTP batch/single, native INSERT-returning private policy checks, query-canceled/missing-partition/unavailable-database/connect-rate errors, tenant database capacity, authorization queue exhaustion plus its rolling 30-second error-window rejection/recovery, ack/self and validation pass shared tests. |
| 4. Presence and replay | Complete for tested client contract | Single-node differential tests; two-node recovery, cross-node diffs and crashed-node cleanup; private database Broadcast replay and de-duplication. |
| 5. PostgreSQL Changes and RLS | Core complete | Real pgoutput stream, typed joins/filters, selection, privileges, claims RLS, multiple IDs, bounded `poll_max_changes` transaction chunks, independent database-event admission, commit-aware acknowledgement, native-default/custom region placement, leader failover/rebalance and idle-slot maintenance. Shared and repeated two-node fault tests pass. |
| 6. Tenant schema and lifecycle | Complete for pinned final schema | Source-derived final schema, 76 baseline versions, feature-gated optional Admin migration, management/runtime role split, partitions, functions, grants, RLS, publication, janitor and inspect-only guards pass disposable migration tests. |
| 7. Go multi-node coordination | Complete for tested Go-only topology | Broadcast batching, Presence membership, no-sticky long-poll, global reservations/rate leases, encrypted master writes, CDC region placement/relay/election/rebalance and SIGKILL cleanup pass. No native interoperability. |
| 8. OpenAPI, metrics and operations UI | Functional core complete; native internals partial | Exact pinned OpenAPI, core metrics, request IDs and operational URLs/Basic Auth pass differential tests. Go all-node/region collection, inactive-tenant label cleanup, metrics push, read-only/masked SQL Inspector, node/tenant/migration/process diagnostics, Cloudflare ZTA, OTLP traces, native-protocol Logflare batches and billing aggregate logs work. LiveView and BEAM/PromEx breadth remain different; provider integrations have mock rather than live-service evidence. |
| 9. Performance baseline | Complete for local burst scope | Seven-run 20-client Go/native single-node and Go two-node Broadcast samples, fresh three-run two-client samples, raw values, image size and idle point samples documented. |
| 10. Production equivalence | Open | Code security review and reachable-vulnerability remediation are complete. Deployment security/infrastructure review, broader negative/fault/type coverage, fixed-resource capacity/soak, migration/rollback rehearsal and SLOs remain. |

## Remaining work

### P0: required before claiming unconditional production equivalence

1. Define which remaining native operational facilities the target deployment actually requires. Functional Go pages, request IDs, stale-metric cleanup, metrics push, control replica/master routing, tenant CDC placement/rebalancing, OTLP HTTP spans, native BERT Logflare batches and billing aggregate logs are implemented. Exact LiveView/BEAM/PromEx internals remain optional deployment decisions; Cloudflare ZTA, OTLP and Logflare still need validation with the deployment's real providers, credentials and policies, and deeper database/channel tracing must be confirmed if required. The pinned source contains a per-tenant/channel log-throttle primitive, but no pinned call site supplies its throttle option; Go does not reproduce that currently dormant internal primitive.
2. **Code-level review completed:** JWT/JWKS algorithms and claim validators, forwarded authorization headers, private-channel RLS, tenant isolation, control-event retention/encryption, database roles and dependencies were reviewed. Expired Cloudflare-token acceptance and reachable toolchain/dependency advisories were fixed; `make security` is clean. The [security report](docs/SECURITY.md) records the trusted-control-database, native AES-ECB, privileged SQL Inspector and least-privilege/TLS/provider boundaries that still require deployment-specific review.
3. Rehearse a real cutover on a physical clone: backup, native-to-Go start, schema/slot observation, rollback restore and disaster recovery. Do not treat version-specific fixture reuse as arbitrary upgrade/downgrade proof.
4. Establish production performance evidence under fixed CPU/memory and realistic connection/tenant/payload distributions: stepped saturation, slow consumers, reconnect storms, mixed Broadcast/Presence/CDC, CDC/RLS throughput, repeated node/database faults and multi-hour soak.
5. Define SLOs and loss semantics, especially the clustered Broadcast enqueue-to-commit window, outbound queue overflow, PostgreSQL bus outage, durable slot lag and disk-pressure behavior.

### P1: broaden protocol and database equivalence

1. Continue differential enumeration beyond the now-covered malformed-text survival and exhaustive truncated-header/field-overrun/server-only-type survival for supported inbound binary layouts, V1 long-poll, long-poll CORS/missing-session/malformed-message recovery, empty-poll timeout, V1/V2 leave, duplicate joins, selected topic/JWT/replay errors and invalid-refresh topic shutdown: valid maximum-length binary combinations, close codes, heartbeat/timeout races and every HTTP validation body.
2. Expand private Broadcast/Presence beyond the now-covered authenticated and anon allow/deny, revoked SELECT grant, unavailable-database fail-closed behavior, three-error/five-second connect limiting and recovery with exact HTTP/WS responses, insufficient tenant database capacity, `db_queue_target` authorization checkout exhaustion and follow-on 30-second authorization-error rejection/recovery, forwarded-header, database-backed service-role replay, WebSocket/HTTP Broadcast and Presence paths, plus real HTTP query-cancellation and missing-partition errors: remaining WebSocket fault timing/log behavior, database initialization and RPC errors.
3. Expand PostgreSQL Changes beyond the now-verified high-precision scalar/UUID/JSONB/bytea/temporal/built-in-and-derived-array/range/enum/domain/composite/null, unchanged-TOAST, additive/destructive column changes, publication remove/re-add, DEFAULT/FULL/custom-index replica identity and oversized-record 413 cases: exact wal2json threshold boundaries, further TOAST edges and additional historical PostgreSQL versions.
4. Stress CDC leader churn and control/tenant database interruptions while asserting no missing acknowledged changes, bounded duplicate replay and bounded WAL retention. Chunked delivery is intentionally at least once until its transaction commit LSN is acknowledged.
5. Add migration tests from each supported historical native schema. Keep unknown/newer schemas mutation-free; never promise rollback to an older image without a restore.

### P2: operational polish

1. Add replacement runbooks and alerts for connection limits, queue saturation, cluster membership, event-table cleanup, CDC leader/slot lag, janitor failures and tenant DB availability.
2. Add metric families only where their semantics are real; do not fabricate BEAM/Phoenix/gen_rpc values. Document dashboard query migrations.
3. Add release metadata, SBOM/vulnerability scanning, image signing, graceful rolling-update tests and Kubernetes examples if this becomes a deployable distribution.

## Acceptance rules

A row may be marked “differentially verified” only when the same black-box assertion passes against Go and the pinned native image. Source inspection or a Go-only unit test is “implemented,” not differential proof. Go-cluster tests prove only Go-to-Go behavior. Local burst benchmarks are not capacity or SLO evidence.

The rewrite can be called functionally equivalent only after every capability required by the intended deployment is either differentially verified or explicitly removed from that deployment contract. It can be called production-ready only after the P0 items are completed in the target environment.

## Current release decision

The current build is suitable for protocol compatibility testing and Go-only multi-node evaluation against Supabase Realtime `v2.111.1`. It should not yet be presented as an unconditional production-equivalent replacement because the native operational ecosystem, arbitrary migration/rollback compatibility, and production-shaped reliability/capacity proof remain open.
