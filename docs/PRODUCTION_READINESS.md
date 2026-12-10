# Production readiness test report

[中文](PRODUCTION_READINESS.zh-CN.md) · [README](../README.md) · [Performance](PERFORMANCE.md) · [Compatibility](COMPATIBILITY.md)

## Decision

**The local gates pass as of 2026-09-23.** The mixed workload, slow-consumer isolation, reconnect storm, CDC fault, cluster recovery, shared Docker E2E, and final 24-hour soak all pass in the local two-node environment. CDC now exposes fixed-cardinality pipeline-stage counters, does not acknowledge a logical-replication or durable cluster event when subscriber processing returns an error, and rechecks only initially hidden RLS rows with two bounded fresh READ COMMITTED statements. Every recheck still executes the tenant's PostgreSQL RLS policy; persistent denials remain hidden.

**The original silent CDC gap is closed by the tested local configuration.** The final clean 24-hour exact-ID rerun delivered all 86,400 committed IDs to each independent subscriber with no missing or duplicate ID, zero operation errors, and no stability violation. It observed two initially hidden RLS reads; both recovered inside the bounded recheck and none remained hidden. This closes the earlier failures of 1 and 3 missing IDs out of 86,399. Production approval remains conditional on production-like TLS/ingress, network-latency, instance-size, and SLO validation, which this disposable local run does not cover.

These results apply only to the disposable development environment described below. They are evidence for the fixes, not a general capacity claim.

## Environment and evidence

- Host: 8 logical CPUs, 30 GiB RAM, no swap, Linux `6.1.150-174.273.amzn2023.x86_64`.
- Docker: client/server 25.0.8.
- Realtime: two Go nodes, each limited to 2 CPUs and 2 GiB, ports 14500 and 14501.
- PostgreSQL: `supabase/postgres:17.6.1.127`, limited to 2 CPUs and 4 GiB, `wal_level=logical`, port 26432.
- Cluster: PostgreSQL-backed two-node coordination, 250 ms heartbeat, 1.5 s node timeout.
- Normal outbound queue: 4096; the deterministic slow-consumer test uses 64.
- Original capacity run: `artifacts/production-tests/20260920T031341Z/`.
- Optimized scenario reports: `artifacts/production-tests/20260920-optimizations/`.
- Completed failed soaks: `artifacts/production-tests/20260920T084748Z/` and `artifacts/production-tests/20260921T114925Z/`.
- Recovery regressions: `artifacts/production-tests/20260921-recovery-fixes/`.
- Post-fix smoke: `artifacts/production-tests/20260921-recovery-soak-smoke/`.
- Delivery-ack fault regression: `artifacts/production-tests/20260922-cdc-delivery-ack/`.
- Post-ack normal mixed regression: `artifacts/production-tests/20260922-post-ack-fix/`.
- Aborted RLS-localization soak: `artifacts/production-tests/20260922T155300Z/`.
- Post-RLS high-rate CDC diagnostic: `artifacts/production-tests/20260922-rls-retry-diagnostic/`.
- Post-RLS full short regression: `artifacts/production-tests/20260922-rls-retry-regression/`.
- Final post-startup-fix mixed/CDC regression: `artifacts/production-tests/20260922-final-regression/`.
- One-checkpoint dirty-baseline abort: `artifacts/production-tests/20260922T182300Z/`.
- Completed clean post-RLS soak: `artifacts/production-tests/20260922T184252Z/`.

The reports are machine-readable and intentionally gitignored. The load stack is isolated in `compose.load.yml` and does not modify the normal development or native-comparison containers.

## Results

| Test | Status | Main evidence |
|---|---|---|
| Capacity staircase | Pass within tested range | 250/500/750/1000/1250/1300 active connections; zero connection failures, exact deliveries, and zero queue-full errors at every level. |
| Realistic mixed workload | Pass, 5 minutes | Zero operation errors; global p99 20.38 ms; both independent CDC subscribers received 1492/1492 unique IDs with zero duplicates; CDC p99 was 27.42/32.94 ms. |
| Slow consumer | Pass | Six healthy clients received 1050/1050 expected deliveries; the non-reading client was removed at the first observed queue overflow. |
| Reconnect storm | Pass | Three fresh 1000-connection storms completed with 1000/1000 joins and p99 2.43-3.15 s; the tenant database pool peaked at its configured limit of 10. |
| CDC stress and faults | Pass | All 3119 acknowledged IDs were delivered through tenant-authorization connection termination, leader kill/restart, and PostgreSQL outage; zero missing IDs, 154 duplicate deliveries under at-least-once replay, and 0.574 s write recovery. |
| Required soak | **Pass, 24 hours** | Container exited 0 after `24h0m0s`; both independent subscribers received 86,400/86,400 unique CDC IDs with zero missing/duplicates and zero client read errors. There were zero operation errors, 43,199/43,199 reconnects, and 8,639 long-poll cycles. The post-warm-up stability gate passed with no violations. |

### 1. Capacity staircase

The assumed peak was 1000 concurrent connections. Passing 1300 provides the requested 30% tested margin for that assumption, so the current **provisional deployment ceiling is 1000 connections across this two-node shape** until a production-like run says otherwise.

| Connections | Join p99 | Delivery/s | Delivery p99 | Total RSS | Goroutines | Failures |
|---:|---:|---:|---:|---:|---:|---:|
| 250 | 348.69 ms | 55,067 | 77.94 ms | 281.0 MB | 1,037 | 0 |
| 500 | 470.02 ms | 64,509 | 148.74 ms | 312.4 MB | 2,037 | 0 |
| 750 | 495.32 ms | 71,445 | 200.84 ms | 352.7 MB | 3,037 | 0 |
| 1000 | 436.67 ms | 63,473 | 301.73 ms | 360.5 MB | 4,037 | 0 |
| 1250 | 533.05 ms | 51,966 | 453.36 ms | 364.5 MB | 5,038 | 0 |
| 1300 | 168.46 ms | 68,160 | 363.47 ms | 380.8 MB | 5,237 | 0 |

No automatic bend was declared by the test rule. The 1250 level nevertheless warns that throughput can fall while delivery p99 rises. The 1300 join p99 covers only the final 50 incremental joins and is not directly comparable with the 250-join steps. This short-burst test establishes a tested range, not the true saturation point.

### 2. Mixed workload

The five-minute run maintained 67 baseline WebSocket clients plus periodic reconnect clients across one hot tenant and ten low-traffic tenants.

- Sent 14,956 JSON messages, 2,991 binary messages, 5,982 private messages, 1,495 Presence operations, and 1,495 committed CDC inserts.
- Completed 149/149 reconnects and 29 long-poll cycles; JWT refresh ran every 15 seconds.
- Recorded 490,581 global latency samples: p50 2.75 ms, p95 27.78 ms, p99 35.89 ms.
- Each of two independent CDC subscribers received 1495/1495 unique IDs with zero duplicates; their p99 values were 44.03 ms and 41.06 ms.
- Operation errors, queue-full errors, and unexpected client read errors were all zero.

The previously reported eight CDC duplicates were a harness accounting defect: two multicast subscribers shared one observer, so deliveries to the second subscriber were labeled as duplicates. The harness now measures each subscriber independently and waits for each committed ID. A one-minute smoke test after the final observer and idle-unsubscribe changes also passed with both subscribers at 296/296 unique IDs and zero duplicates.

### 3. Slow consumer

With a 64-entry outbound queue, one client stopped reading while six healthy consumers continued receiving 64 KiB messages.

- 225 messages were sent; healthy clients received 1350/1350 expected deliveries.
- Exactly one `MessageQueueFull` event was recorded before the slow connection was removed.
- 30 health requests completed with zero failures.
- Peak combined RSS was 84.9 MB.
- The harness observed the connection as closed in its next sample after overflow (reported as effectively 0 ms at the sampling resolution).

The server now immediately terminates a connection on its first full outbound queue instead of waiting behind a blocked writer and its socket deadline. This reduced the prior approximately 9.49-second retention window while preserving healthy-client delivery.

### 4. Reconnect storm and tenant pool

| Cycle | Attempts | Successes | Elapsed | Join p50 | Join p95 | Join p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1000 | 1000 | 1.74 s | 913.13 ms | 1699.80 ms | 1704.31 ms |
| 2 | 1000 | 1000 | 1.55 s | 1487.59 ms | 1527.21 ms | 1532.21 ms |
| 3 | 1000 | 1000 | 1.58 s | 1506.32 ms | 1544.51 ms | 1555.77 ms |

All joins succeeded with zero queue-full errors. Compared with the prior 2.85-3.00 s p99 range, the new 1.53-1.70 s range is about 40-48% lower. The main changes were an atomic cluster reservation query and coalesced asynchronous cluster gauge refreshes instead of synchronous database queries on every connection open/close.

After forcing the hot tenant database manager cold, 100 simultaneous private/RLS joins all succeeded. Join p99 was 380.89 ms and `application_name='realtime_connect'` peaked at 10 connections, exactly matching the configured per-node pool.

### 5. CDC stress and faults

The scenario combines a 2000-row transaction with 2 KiB rows, continuous 20 Hz writes, a kill/restart of the preferred CDC node, and a PostgreSQL outage.

- Acknowledged rows: 2844 (2000 large-transaction rows plus 844 successful continuous writes).
- Delivered unique acknowledged IDs: 2844; missing acknowledged IDs: **0**.
- Duplicate deliveries: 188. The contract remains at-least-once, so consumers must be idempotent.
- Expected write failures while PostgreSQL was unavailable: 136.
- First successful write after PostgreSQL restart: 0.72 seconds.
- WAL growth: 5.63 MB; maximum sampled replication-slot lag: 6744 bytes; ending lag: 3048 bytes.
- Fault-window delivery p50/p95/p99: 452.14 ms / 9.88 s / 15.55 s over 3032 deliveries, including replay backlog after the deliberate failures.

The prior 2610 missing IDs had two concrete causes:

1. Cross-node JSON decoding converted 18-digit PostgreSQL primary keys to `float64`, so RLS lookups queried rounded IDs. Cluster CDC decoding now preserves numbers with `json.Number`, with a bigint regression test.
2. The PostgreSQL `LISTEN` loop returned permanently after connection acquisition failed. It now reconnects with bounded exponential backoff and replays persisted cluster events by sequence after a notification gap.

CDC relay now uses bounded 128-change batches, and RLS authorization is set-wise per schema/table/event group instead of one transaction and query per change. This removed the relay backlog that amplified the fault window. Replay deliberately favors no loss, so duplicates after leader/database recovery remain expected.

The first completed 24-hour run then exposed a narrower tail-loss condition. It committed 86,399 CDC IDs, while subscriber A received 86,396 and subscriber B received 86,398. Resource stability itself passed: RSS slope was 2.07 MiB/hour, goroutine slope 0.084/hour, database-connection slope 0.013/hour, metric-series slope 0.128/hour, maximum slot lag 2.03 MiB, and Presence never exceeded three rows.

Three post-run changes close the remaining paths:

1. A committed database change no longer disappears when PostgreSQL-backed cluster rate coordination times out. Only `db_events` temporarily falls back to the process-local native-style limiter; client-originated writes remain fail-closed.
2. The cluster listener periodically replays a bounded overlap of durable events, so a persisted event is recovered even if `NOTIFY` is lost while the database is stalled or reconnecting.
3. Each node retains its desired connection, CDC-subscription, and CDC-status state in memory and reconciles its owned rows on every maintenance pass. An over-aggressive stale cleanup during a database stall therefore cannot permanently erase live ownership.

The Docker cluster test deletes all three owned-state row types and verifies automatic reconstruction, then inserts a durable event without `NOTIFY` and verifies periodic replay. Those fixes passed their deterministic regressions, but the next full run still missed four sparse events. Its subscribers received 86,398 and 86,396 of 86,399 exact expected IDs. The missing IDs were `1790049062832577931` on the first subscriber and `1790043625831786195`, `1790049062832577931`, and `1790051825828666440` on the second. The final barrier arrived on both streams, proving these were earlier gaps rather than an incomplete tail drain. There were no duplicates, operation errors, client errors, or queue-full errors, and the stability evaluator passed.

The remaining acknowledgement boundary is now closed explicitly:

1. CDC callbacks return processing errors. The logical-replication owner does not advance the commit LSN after a relay, authorization, or filter failure, so PostgreSQL can replay the transaction.
2. A remote durable cluster event is added to `seenEvents` and advances `eventCursor` only after its handler succeeds. Failed delivery forces reconnect/replay instead of silently de-duplicating the event forever.
3. `realtime_cdc_pipeline_events_total{stage,region}` and the production harness expose decoded, relayed, received, authorization, RLS visibility, rate-limit, enqueue, and failure stages without tenant- or row-level metric cardinality.

The deterministic fault regression repeatedly terminated `supabase_realtime_admin` sessions while a 2,000-row transaction and continuous writes were active, then killed/restarted the leader and stopped/restarted PostgreSQL. It observed an authorization failure and delivered all 3,123 committed IDs with zero missing, 129 expected replay duplicates, 0.628-second write recovery, and 656,000-byte maximum sampled slot lag. A subsequent normal five-minute mixed run delivered 1,494/1,494 IDs to each subscriber with zero missing, duplicates, operation errors, client errors, or queue overflows; CDC p99 was 29.40 ms and 34.53 ms.

### 6. Soak

An earlier soak collected about four hours of checkpoints but was stopped when executable fixes landed. Its checkpoints remain at `artifacts/production-tests/20260920T031341Z/soak-before-optimizations.checkpoints.jsonl` and are not acceptance evidence.

The first 24-hour run, `20260920T084748Z`, completed but failed overall because its subscribers missed 3 and 1 CDC IDs. Its stability evaluator passed all thresholds over 23 hours after warm-up, so the failure is specifically a delivery-correctness failure rather than a resource-growth failure. Its final report remains at:

```text
artifacts/production-tests/20260920T084748Z/soak.json
```

The second run, `20260921T114925Z`, also completed and failed CDC correctness with 1 and 3 missing IDs out of 86,399, while its stability evaluation passed. Over the post-warm-up 23-hour window, RSS slope was about 2.35 MiB/hour, goroutine slope 0.013/hour, database-connection slope -0.009/hour, metric-series slope approximately zero, maximum slot lag 998,880 bytes, and maximum Presence rows two. Its final report is:

```text
artifacts/production-tests/20260921T114925Z/soak.json
```

After the delivery-ack fix, the run in container `go-realtime-load-soak-20260922T155300Z` was stopped intentionally after 121 checkpoints rather than being presented as acceptance evidence. At its last checkpoint, owner node `load-a` had decoded and durably persisted 7,260 changes but reported `rls_visible=7259` and `rls_hidden=1`; delayed node `load-b` delivered all 7,260 under the same claims. A settled 45-minute source-versus-relay SQL comparison was exact at 2,690/2,690 with no missing or duplicate ID. This localized the remaining gap after durable relay to the immediate owner-side RLS lookup. The evidence and stop boundary are recorded in:

```text
artifacts/production-tests/20260922T155300Z/ABORTED.md
```

The follow-up fix re-evaluates only initially hidden rows after 2 ms and 8 ms using the same PostgreSQL RLS query. A 15-minute 100 Hz CDC diagnostic then delivered all 89,394 expected workload IDs to both subscribers with zero missing and duplicates; source and durable relay were exact at 89,395/89,395 including the barrier, all CDC failure stages stayed zero, and no node error logs appeared. The diagnostic's overall result was still false because one non-CDC mixed operation failed before stage-specific harness errors were added; it is CDC localization evidence, not a full mixed-workload pass. The subsequent complete short suite passed and is stored at `artifacts/production-tests/20260922-rls-retry-regression/`.

Resetting the load stack also exposed two startup/test-order defects before the final soak: the PostgreSQL healthcheck accepted the image's temporary Unix-socket init server, and concurrent control migrations could race while PostgreSQL created an implicit table type. Compose readiness now checks TCP, control bootstrap runs atomically under a per-schema transaction advisory lock, and the cluster test creates its own fixtures. Empty-volume concurrent two-node startup, `make cluster-test`, `make docker-test`, and `make verify` all pass. The final regression at `artifacts/production-tests/20260922-final-regression/` delivered 1,492/1,492 mixed-workload IDs to each subscriber with zero operation errors and delivered 3,119/3,119 acknowledged IDs through the fault sequence with zero missing. A first one-checkpoint soak attempt was discarded because it inherited cumulative fault-test counters; `artifacts/production-tests/20260922T182300Z/ABORTED.md` records that boundary.

A clean 24-hour post-RLS run completed in container `go-realtime-load-soak-20260922T184252Z` (exit 0). Before launch, both node-local CDC metric families and the durable event/presence tables were verified at zero. It wrote one resource checkpoint per minute to:

```text
artifacts/production-tests/20260922T184252Z/soak.json.checkpoints.jsonl
```

The final `soak.json` records a completed `24h0m0s` run: 86,400 inserted/expected IDs, `[0, 0]` missing IDs, `[86,400, 86,400]` subscriber unique counts, zero subscriber duplicates, and zero operation errors. A final retained-window SQL check after shutdown also found source 3,572, durable-relay 3,572, and zero missing/extra/duplicate IDs. The harness committed a final CDC barrier, waited for both ordered subscriber streams to reach it, and compared the exact expected-ID sets. It recorded two RLS retries and recoveries, with zero final RLS-hidden rows and zero authorization, enqueue, rate-limit, or relay-persist errors.

The runner ignored the first hour as warm-up. Its post-warm-up stability gate passed 1,381 samples over `22h59m59s`: RSS slope 2.39 MiB/hour (limit 10), goroutines 0.017/hour (limit 5), database connections -0.007/hour (limit 1), metric series 1.662/hour (limit 2), and cluster-event rows -0.008/hour (limit 500). Peak replication-slot lag was 1,547,280 bytes (limit 64 MiB); Presence never exceeded 2 rows (limit 100). Metrics ended at 675 series after a one-time unauthenticated `/metrics` 403 route-series step; the evaluated slope remained below the gate. WAL generation was 463,512,820 bytes/hour; continuous writes necessarily generate WAL, so it is reported rather than treated as a leak.

Monitor it with:

```bash
docker ps --filter name=go-realtime-load-soak-20260922T184252Z
docker logs --tail 100 go-realtime-load-soak-20260922T184252Z
wc -l artifacts/production-tests/20260922T184252Z/soak.json.checkpoints.jsonl
```

The completed report confirms bounded RSS, goroutines, connections, event/presence tables, replication-slot lag, error counters, and metric cardinality for this local configuration.

## Verification and reproduction

The current source passed `make verify`, including unit tests, the race detector, `go vet`, and `govulncheck` with no known reachable vulnerabilities. It also passed `make cluster-test` and `make docker-test`, covering encrypted control RPC, cross-node transports, Broadcast/Presence, CDC placement/failover/rebalance, global quotas, owned-state reconciliation, durable-event replay without notification, crashed-node cleanup, shared protocol behavior, authorization failures, and CDC RLS.

```bash
# Capacity, mixed, slow-consumer, reconnect, and CDC scenarios.
make production-test

# Foreground soak or a short driver smoke test.
make production-soak
SOAK_DURATION=5m make production-soak

# Detached 24-hour run.
make production-soak-detached
```

Individual scenarios accept `-output` for JSON evidence:

```bash
GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath \
GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache \
go run ./test/production -scenario reconnect \
  -output artifacts/production-tests/manual/reconnect.json
```

## Required actions before production

1. Repeat the completed local exact-ID soak, capacity, reconnect, slow-consumer, and CDC-fault testing on production-like instances through the intended TLS/ingress and network path.
2. Make the 1000-connection provisional ceiling and admission limits explicit for this two-node shape; raise them only after a production-like staircase demonstrates at least 30% headroom.
3. Require idempotency keys or equivalent deduplication in every CDC consumer and alert on replay/duplicate rate.
4. Set production SLO thresholds for join and delivery latency. In particular, account for the 15.55 s CDC p99 observed while draining replay backlog during deliberate faults.
