# Docker performance comparison

[中文](PERFORMANCE.zh-CN.md) · [README](../README.md) · [Compatibility](COMPATIBILITY.md)

## Result

On this development host, Go delivered more messages per second than the pinned native container in both single-node Broadcast scenarios, with lower p50/p95/p99. Sequential join was slower for Go in the short two-client phase and faster in the noisy 20-client median. Two-node Go delivered slightly less than Go single-node and had higher p50/p95/p99; sequential join was also slower because clients were distributed across the PostgreSQL-backed cluster bus.

Every recorded sample delivered exactly the expected count with zero client-observed failures.

Per-metric median of seven sequential runs for the 20-client scenarios and three fresh sequential runs for the two-client scenarios:

| Scenario | Runtime | Join | Ingress msg/s | Delivery/s | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|---:|---:|
| 2 clients, 5,000 messages | Go, 1 node | 31.51 ms | 29,025 | 29,025 | 46.42 ms | 73.26 ms | 75.88 ms |
| 2 clients, 5,000 messages | Native, 1 node | 12.91 ms | 21,142 | 21,142 | 73.33 ms | 122.46 ms | 125.10 ms |
| 20 clients, 2,000 messages | Go, 1 node | 80.64 ms | 4,966 | 94,348 | 133.03 ms | 265.12 ms | 307.78 ms |
| 20 clients, 2,000 messages | Native, 1 node | 107.07 ms | 4,404 | 83,684 | 194.18 ms | 340.83 ms | 351.54 ms |
| 20 clients, 2,000 messages | Go, 2 nodes | 203.94 ms | 4,696 | 89,215 | 172.04 ms | 292.39 ms | 348.18 ms |

The 20-client scenario produces 38,000 subscriber deliveries because one publisher sends 2,000 messages to 19 peers.

## Relative observations

For these medians:

- Go single-node throughput was 37.3% higher for two clients and 12.7% higher for 20 clients.
- Go sequential join time was 144.1% higher for two clients and 24.7% lower for 20 clients.
- At two clients, Go p50/p95/p99 were 36.7%/40.2%/39.3% lower.
- At 20 clients, Go p50/p95/p99 were 31.5%/22.2%/12.4% lower.
- Go two-node delivery throughput was 5.4% below the Go single-node median; p50/p95/p99 were 29.3%/10.3%/13.1% higher, and join was 152.9% higher.

Join only measures sequential WebSocket connection and entry into a public channel configured with Presence disabled and no PostgreSQL Changes subscriptions. Its run-to-run spread is high, especially for the short two-client phase. These ratios describe only this burst test and should not be generalized to production capacity.

## Raw runs

| Runtime/scenario | Run | Delivery/s | Join ms | p50 ms | p95 ms | p99 ms | Failures |
|---|---:|---:|---:|---:|---:|---:|---:|
| Go 1-node, 2 clients | 1 | 26,243.630 | 48.401 | 55.048 | 80.675 | 82.029 | 0 |
| Go 1-node, 2 clients | 2 | 29,535.534 | 31.507 | 34.116 | 54.261 | 56.389 | 0 |
| Go 1-node, 2 clients | 3 | 29,024.795 | 29.853 | 46.423 | 73.263 | 75.877 | 0 |
| Native 1-node, 2 clients | 1 | 21,141.740 | 30.226 | 73.326 | 122.459 | 124.382 | 0 |
| Native 1-node, 2 clients | 2 | 20,185.388 | 10.108 | 89.983 | 144.521 | 147.712 | 0 |
| Native 1-node, 2 clients | 3 | 21,684.597 | 12.910 | 69.486 | 119.708 | 125.097 | 0 |
| Go 1-node, 20 clients | 1 | 93,191.047 | 97.458 | 133.025 | 263.108 | 296.429 | 0 |
| Go 1-node, 20 clients | 2 | 92,651.881 | 77.605 | 180.019 | 298.344 | 356.723 | 0 |
| Go 1-node, 20 clients | 3 | 103,984.287 | 80.641 | 102.506 | 246.155 | 280.977 | 0 |
| Go 1-node, 20 clients | 4 | 95,359.757 | 79.523 | 182.888 | 292.397 | 307.777 | 0 |
| Go 1-node, 20 clients | 5 | 94,347.517 | 79.699 | 108.604 | 254.972 | 296.338 | 0 |
| Go 1-node, 20 clients | 6 | 99,018.440 | 82.913 | 178.716 | 301.971 | 339.660 | 0 |
| Go 1-node, 20 clients | 7 | 94,195.030 | 87.241 | 123.594 | 265.117 | 326.742 | 0 |
| Native 1-node, 20 clients | 1 | 83,058.057 | 107.499 | 215.518 | 378.966 | 384.545 | 0 |
| Native 1-node, 20 clients | 2 | 83,684.264 | 148.252 | 172.616 | 251.440 | 284.224 | 0 |
| Native 1-node, 20 clients | 3 | 88,421.600 | 114.357 | 194.179 | 349.996 | 363.756 | 0 |
| Native 1-node, 20 clients | 4 | 87,322.713 | 107.073 | 197.110 | 324.553 | 351.540 | 0 |
| Native 1-node, 20 clients | 5 | 80,290.443 | 72.132 | 146.208 | 340.829 | 349.198 | 0 |
| Native 1-node, 20 clients | 6 | 84,436.060 | 73.948 | 164.243 | 278.280 | 292.250 | 0 |
| Native 1-node, 20 clients | 7 | 73,962.535 | 74.563 | 254.055 | 388.360 | 399.334 | 0 |
| Go 2-node, 20 clients | 1 | 85,986.105 | 189.299 | 172.039 | 284.372 | 325.683 | 0 |
| Go 2-node, 20 clients | 2 | 89,886.785 | 205.747 | 216.910 | 315.046 | 354.843 | 0 |
| Go 2-node, 20 clients | 3 | 90,999.384 | 211.396 | 136.419 | 292.387 | 352.876 | 0 |
| Go 2-node, 20 clients | 4 | 89,215.499 | 184.252 | 78.740 | 215.635 | 250.652 | 0 |
| Go 2-node, 20 clients | 5 | 96,561.641 | 203.938 | 234.288 | 340.048 | 355.676 | 0 |
| Go 2-node, 20 clients | 6 | 84,877.252 | 208.533 | 172.938 | 301.589 | 348.184 | 0 |
| Go 2-node, 20 clients | 7 | 88,675.097 | 197.274 | 155.321 | 230.097 | 274.749 | 0 |

The large spread between individual latency and throughput runs is itself important evidence: even seven short bursts are not a stable capacity or latency distribution.

## Test environment

- Date: 2026-09-13 UTC
- Host kernel: Linux `6.1.150-174.273.amzn2023.x86_64`
- CPU: 8 logical CPUs, Intel Xeon Platinum 8259CL at 2.50 GHz
- Memory: 30 GiB, no swap
- Docker client/server: 25.0.8
- Database for both: `supabase/postgres:17.6.1.127`
- Go image: local multi-stage Go 1.26.8/Alpine build, `sha256:7a8dd2a078e44c720ed6e651b8285c3d4201041b60fe214965186eacdc06a932`
- Native image: `supabase/realtime:v2.111.1`
- Native source: `v2.111.1`, commit `c0fd939282bfe5a810d2c107957b9d2947315b5d`
- Protocol: Phoenix V2 JSON WebSocket Broadcast
- Payload: sequence, nanosecond timestamp string and 64 padding bytes
- Topology: one publisher; all other clients join one public topic
- Tenant event limit: 100,000/s
- Client distribution in the Go cluster run: round-robin across two nodes

The timer starts immediately before the first write and stops after every expected subscriber delivery. Latency is the receiver timestamp minus the timestamp embedded immediately before the sender writes the frame. Join time includes sequential connection and channel joins, not container startup or Go compilation.

Go and native single-node runs were executed separately to avoid benchmark-to-benchmark CPU contention. The two-node Go result measures the Go PostgreSQL cluster bus; it is not a native-cluster benchmark.

## Reproduction

Start both single-node targets and run one standard sample:

```bash
make docker-up
make native-up
make perf-go
make perf-native
```

Run the disposable two-node Go benchmark:

```bash
make perf-cluster
```

The benchmark accepts multiple endpoints through `REALTIME_WS_URLS`; clients are assigned round-robin:

```bash
REALTIME_WS_URLS='ws://tenant-one.localhost:14400/socket/websocket,ws://tenant-one.localhost:14401/socket/websocket' \
GOTOOLCHAIN=auto \
GOPATH=/tmp/go-realtime-gopath \
GOCACHE=/tmp/go-realtime-cache \
GOMODCACHE=/tmp/go-realtime-modcache \
go run ./test/perf -clients 20 -messages 2000 -payload-bytes 64 -timeout 45s
```

To reproduce the reported medians, run each 20-client target seven times and each two-client target three times sequentially, then compute each column's median independently. The final collection added no deliberate pause beyond the separate `go run` process startup; the benchmark tenant uses high join/event limits so the sample focuses on transport. The tool emits one JSON object per run.

Before final collection, an observability probe accidentally overwrote the shared benchmark tenant and rapid repetitions reached its default join limit. That diagnostic timeout was excluded. The probes were isolated to dedicated tenants, the benchmark tenant was restored, each runtime was restarted, and every sample reported above then completed with the expected count.

## Footprint point sample

| Metric | Go | Native | Observation |
|---|---:|---:|---|
| Docker image bytes | 36,595,438 | 347,983,451 | Native was 9.5 times the Go image size |
| Idle container memory | 5.562 MiB | 198.6 MiB | Native used 35.7 times the Go median sample |
| Idle container PIDs | 13 | 40 | Runtime/container process accounting, including health-check timing |

The image values came from `docker image inspect`. Memory/PIDs are medians of three post-restart `docker stats --no-stream` samples: Go 5.445/5.562/5.617 MiB with 13 PIDs, native 210.2/198.6/196.8 MiB with 40 PIDs. The Go sample includes an idle one-connection control read-replica pool. Health checks can briefly affect process counts. These are still short point samples, not steady-state distributions.

## Cluster optimization represented by these numbers

The initial synchronous implementation performed a control-database operation for every rate event and every cross-node Broadcast. Its first 20-client two-node runs achieved only about 7,400 deliveries/s with roughly five-second p95 latency. That result was rejected as an implementation bottleneck, not presented as the final comparison.

The measured implementation:

- leases bounded global-rate capacity to a node instead of querying PostgreSQL for every event;
- places ordinary Broadcast events in a bounded 65,536-entry process queue;
- batches up to 256 PostgreSQL notifications; and
- embeds sub-7.9 KB events directly in notifications to avoid a lookup query.

Presence state changes, CDC relay and long-poll RPC retain synchronous coordination. Ordinary Broadcast is best-effort: a process crash between queue acceptance and notification commit can lose queued events.

## Interpretation limits

This is a loopback, single-publisher, short burst on a shared development host. It does not establish a production capacity number or SLO. It does not cover:

- fixed CPU/memory cgroups or repeatable isolated hardware;
- hundreds of thousands of connections, stepped saturation, or multi-tenant fairness;
- TLS, ingress, WAN latency, packet loss, slow readers, or mobile reconnect behavior;
- mixed Broadcast/Presence/CDC workloads;
- PostgreSQL Changes throughput, RLS authorization cost, large rows, TOAST, or replication lag;
- database outage, long network partition, repeated leader churn, or WAL disk exhaustion;
- large/binary/compressed payload distributions;
- reconnect storms, long-duration memory growth, or multi-hour soak; or
- native multi-node performance.

Before a production decision, run the intended deployment under declared limits, capture CPU/RSS/GC/database/WAL metrics, use realistic payload and tenant distributions, inject failures, and define an acceptable loss and latency budget.
