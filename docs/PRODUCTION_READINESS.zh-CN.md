# 生产就绪测试报告

[English](PRODUCTION_READINESS.md) · [README](../README.zh-CN.md) · [性能](PERFORMANCE.zh-CN.md) · [兼容性](COMPATIBILITY.zh-CN.md)

## 结论

**截至 2026-09-23，本地 gate 均已通过。** 本地双节点环境中的混合负载、慢消费者隔离、重连风暴、CDC 故障、集群恢复、共享 Docker E2E 及最终 24 小时 soak 均通过。CDC 现在提供固定 cardinality 的 pipeline stage 计数；订阅者处理返回错误时，不再确认 logical-replication 或持久 cluster event；仅对首次 RLS 不可见的行执行两次有界、使用新 READ COMMITTED statement snapshot 的复查。每次复查仍由 PostgreSQL 执行租户 RLS，持续拒绝的行仍保持不可见。

**原始静默 CDC 缺口已在被测本地配置中关闭。** 最终干净的 24 小时精确 ID 复跑向两个独立订阅者各交付全部 86,400 个已提交 ID，缺失和重复均为 0，操作错误为 0，且未触发稳定性违规。期间观察到 2 次初始 RLS 不可见读取，均在有界复查内恢复，没有持续隐藏的记录。这解决了此前 86,399 个 ID 中分别缺失 1 个和 3 个的问题。生产批准仍依赖生产同等 TLS/ingress、网络延迟、实例规格及 SLO 验证；一次性本地测试不覆盖这些范围。

以下结果只适用于所述的一次性开发环境，是修复有效性的证据，不是通用容量结论。

## 环境与证据

- 主机：8 个逻辑 CPU、30 GiB 内存、无 swap，Linux `6.1.150-174.273.amzn2023.x86_64`。
- Docker：客户端/服务端 25.0.8。
- Realtime：两个 Go 节点，每个限制为 2 CPU、2 GiB，端口 14500/14501。
- PostgreSQL：`supabase/postgres:17.6.1.127`，限制为 2 CPU、4 GiB，开启 `wal_level=logical`，端口 26432。
- 集群：PostgreSQL 协调，heartbeat 250 ms，节点超时 1.5 s。
- 正常 outbound queue 为 4096；慢消费者确定性测试使用 64。
- 原始容量报告：`artifacts/production-tests/20260920T031341Z/`。
- 优化后场景报告：`artifacts/production-tests/20260920-optimizations/`。
- 已完成但失败的 soak：`artifacts/production-tests/20260920T084748Z/` 和 `artifacts/production-tests/20260921T114925Z/`。
- 恢复回归测试：`artifacts/production-tests/20260921-recovery-fixes/`。
- 修复后 smoke：`artifacts/production-tests/20260921-recovery-soak-smoke/`。
- 投递确认故障回归：`artifacts/production-tests/20260922-cdc-delivery-ack/`。
- 确认修复后的正常混合回归：`artifacts/production-tests/20260922-post-ack-fix/`。
- 已中止的 RLS 定位 soak：`artifacts/production-tests/20260922T155300Z/`。
- RLS 修复后的高频 CDC 诊断：`artifacts/production-tests/20260922-rls-retry-diagnostic/`。
- RLS 修复后的完整短时回归：`artifacts/production-tests/20260922-rls-retry-regression/`。
- 启动修复后的最终 mixed/CDC 回归：`artifacts/production-tests/20260922-final-regression/`。
- 单 checkpoint 脏基线中止：`artifacts/production-tests/20260922T182300Z/`。
- 已完成的干净 RLS 修复后 soak：`artifacts/production-tests/20260922T184252Z/`。

报告为机器可读 JSON，并已 gitignore。负载环境由 `compose.load.yml` 隔离，不会修改常规开发或原生对比容器。

## 结果汇总

| 测试 | 状态 | 主要证据 |
|---|---|---|
| 容量阶梯 | 在已测范围内通过 | 250/500/750/1000/1250/1300 活跃连接；各级连接失败、投递缺失和 queue-full 均为 0。 |
| 真实混合负载 | 通过，5 分钟 | 操作错误为 0；全局 p99 20.38 ms；两个独立 CDC 订阅者均收到 1492/1492 个唯一 ID，重复为 0；CDC p99 为 27.42/32.94 ms。 |
| 慢消费者 | 通过 | 6 个健康客户端收到 1050/1050 次预期投递；不读客户端在首次检测到队列溢出时即被移除。 |
| 重连风暴 | 通过 | 3 轮各 1000 个连接均 1000/1000 join 成功，p99 为 2.43-3.15 秒；租户数据库连接池峰值为配置上限 10。 |
| CDC 压力与故障 | 通过 | 租户授权连接终止、leader kill/restart 与 PostgreSQL 中断后，3119 个已确认 ID 全部收到；缺失 0，至少一次重放产生重复 154 次，写恢复约 0.574 秒。 |
| 24 小时 soak | **通过，24 小时** | 容器在 `24h0m0s` 后以 exit 0 退出；两个独立订阅者各收到 86,400/86,400 个唯一 CDC ID，缺失、重复和客户端读错误均为 0。操作错误为 0，重连为 43,199/43,199，long-poll 为 8,639 个周期；预热后的稳定性 gate 无违规。 |

### 1. 容量阶梯

假定峰值为 1000 个并发连接。1300 连接通过，证明相对该假设达到了要求的 30% 测试余量。因此，在生产同等环境完成复测前，当前两个节点规格的**暂定部署上限为 1000 连接**。

| 连接数 | Join p99 | 投递/秒 | 投递 p99 | 总 RSS | Goroutine | 失败数 |
|---:|---:|---:|---:|---:|---:|---:|
| 250 | 348.69 ms | 55,067 | 77.94 ms | 281.0 MB | 1,037 | 0 |
| 500 | 470.02 ms | 64,509 | 148.74 ms | 312.4 MB | 2,037 | 0 |
| 750 | 495.32 ms | 71,445 | 200.84 ms | 352.7 MB | 3,037 | 0 |
| 1000 | 436.67 ms | 63,473 | 301.73 ms | 360.5 MB | 4,037 | 0 |
| 1250 | 533.05 ms | 51,966 | 453.36 ms | 364.5 MB | 5,038 | 0 |
| 1300 | 168.46 ms | 68,160 | 363.47 ms | 380.8 MB | 5,237 | 0 |

自动规则未判定明确拐点，但 1250 档吞吐下降、投递 p99 上升，仍是重要预警。1300 档只新增最后 50 个连接，其 join p99 不能与每次新增 250 个连接的档位直接比较。该短突发测试证明的是已测安全范围，而不是真实饱和点。

### 2. 真实混合负载

5 分钟内维持 67 个基线 WebSocket 客户端和周期性重连客户端，覆盖 1 个热点租户及 10 个低流量租户。

- 发送 14,956 条 JSON、2,991 条二进制、5,982 条私有消息、1,495 次 Presence 操作和 1,495 个已提交 CDC insert。
- 149/149 次重连和 29 次 long-poll 全部成功；每 15 秒执行 JWT refresh。
- 490,581 个全局延迟样本：p50 2.75 ms、p95 27.78 ms、p99 35.89 ms。
- 两个独立 CDC 订阅者各收到 1495/1495 个唯一 ID，重复均为 0；各自 p99 为 44.03 ms 和 41.06 ms。
- 操作错误、queue-full 和意外客户端读错误均为 0。

之前报告的 8 次 CDC 重复属于压测工具统计缺陷：两个组播订阅者共用一个 observer，第二个订阅者的正常投递被误标为重复。现在每个订阅者独立计数，并等待每个订阅者收到所有已提交 ID。最后两处 observer/空闲退订修改后的 1 分钟 smoke 也通过，两个订阅者均为 296/296 个唯一 ID、重复 0。

### 3. 慢消费者

将 outbound queue 设为 64，一个客户端完全停止读取，同时 6 个健康消费者继续接收 64 KiB 消息。

- 发送 225 条消息；健康客户端收到 1350/1350 次预期投递。
- 记录到 1 次 `MessageQueueFull` 后慢连接即被移除。
- 30 次健康检查零失败。
- 总 RSS 峰值 84.9 MB。
- harness 在溢出后的下一次采样即观察到连接关闭（在该采样精度下报告为近似 0 ms）。

服务端现在首次遇到 outbound queue 满时立即终止该连接，不再排在阻塞 writer 之后等待 socket deadline。原来约 9.49 秒的滞留窗口已消除，同时健康客户端投递保持完整。

### 4. 重连风暴与租户连接池

| 轮次 | 尝试 | 成功 | 总耗时 | Join p50 | Join p95 | Join p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1000 | 1000 | 1.74 s | 913.13 ms | 1699.80 ms | 1704.31 ms |
| 2 | 1000 | 1000 | 1.55 s | 1487.59 ms | 1527.21 ms | 1532.21 ms |
| 3 | 1000 | 1000 | 1.58 s | 1506.32 ms | 1544.51 ms | 1555.77 ms |

全部 join 成功，queue-full 为 0。相比之前 2.85-3.00 秒的 p99，新范围 1.53-1.70 秒降低约 40-48%。主要改动是原子化 cluster reservation SQL，以及将每次连接开关时的同步数据库 gauge 查询改为合并后的异步刷新。

强制清空热点租户数据库 manager 后，100 个并发 private/RLS join 全部成功；p99 380.89 ms，`application_name='realtime_connect'` 峰值为 10，恰好等于配置的单节点连接池上限。

### 5. CDC 压力与故障

该场景组合 2000 行、每行 2 KiB 的单事务、20 Hz 持续写入、首选 CDC 节点 kill/restart，以及一次 PostgreSQL 中断。

- 已确认行：2844（2000 行大事务 + 844 次成功持续写入）。
- 已投递唯一且已确认 ID：2844；缺失已确认 ID：**0**。
- 重复投递：188。契约仍是至少一次，消费者必须幂等。
- PostgreSQL 不可用期间预期写失败：136。
- PostgreSQL 重启到首次成功写入：0.72 秒。
- WAL 增长 5.63 MB；采样最大 replication-slot lag 6744 字节，结束时为 3048 字节。
- 故障窗口内 3032 次投递的 p50/p95/p99 为 452.14 ms / 9.88 s / 15.55 s，其中包含故障后的 replay backlog。

之前缺失 2610 个 ID 有两个明确原因：

1. 跨节点 JSON 解码将 18 位 PostgreSQL 主键转成 `float64`，RLS 查询使用了舍入后的 ID。现在 cluster CDC 使用 `json.Number` 保留精度，并加入 bigint 回归测试。
2. PostgreSQL `LISTEN` loop 在 acquire 连接失败后永久退出。现在会按有界指数退避重连，并在通知空窗后按序号重放持久化 cluster event。

CDC relay 现在使用上限为 128 个 change 的批次，RLS 授权按 schema/table/event 分组执行集合查询，不再为每个 change 单独启动事务和查询。这消除了会放大故障窗口的 relay 积压。Replay 的优先目标是不丢失，因此 leader/database 恢复后出现重复是预期行为。

第一轮完整 24 小时任务随后暴露了更窄的尾部丢失：共提交 86,399 个 CDC ID，订阅者 A 收到 86,396 个，订阅者 B 收到 86,398 个。资源稳定性本身通过：RSS 斜率 2.07 MiB/小时、goroutine 斜率 0.084/小时、数据库连接斜率 0.013/小时、metric series 斜率 0.128/小时，最大 slot lag 2.03 MiB，Presence 最多 3 行。

针对剩余路径完成了三项修改：

1. PostgreSQL 集群限流协调超时时，已提交的数据库变更不再直接丢弃。只有 `db_events` 临时回退到进程内、原生风格的 limiter；客户端发起的写入仍保持 fail-closed。
2. Cluster listener 周期性重放一段有界重叠的持久事件；即使数据库阻塞或重连期间丢失 `NOTIFY`，持久事件仍可恢复。
3. 每个节点在内存中保留期望的 connection、CDC subscription 和 CDC status，并在每轮维护中对自有行做 reconciliation。数据库抖动期间过度清理 stale 行不再永久抹掉活跃所有权。

Docker 集群测试会删除上述三类自有状态并验证自动重建，再直接插入不带 `NOTIFY` 的持久事件并验证周期重放。这些修复通过了各自的确定性回归，但下一轮完整任务仍出现 4 个稀疏缺口：两个订阅者分别收到 86,398 和 86,396 个、预期 86,399 个 ID。第一个订阅者缺失 `1790049062832577931`；第二个缺失 `1790043625831786195`、`1790049062832577931` 和 `1790051825828666440`。两个流都收到最终 barrier，证明这些是更早的缺口，不是尾部尚未 drain。该轮没有重复、操作错误、客户端错误或 queue-full，稳定性评估通过。

现在显式关闭剩余的确认边界：

1. CDC callback 会返回处理错误。relay、授权或 filter 失败后 logical-replication owner 不再推进 commit LSN，由 PostgreSQL 重放事务。
2. remote 持久 cluster event 只有在 handler 成功后才加入 `seenEvents` 并推进 `eventCursor`；失败会触发重连/重放，不会被永久静默去重。
3. `realtime_cdc_pipeline_events_total{stage,region}` 和生产测试 harness 会记录 decode、relay、receive、授权、RLS 可见性、限流、入队和失败阶段，且不会用 tenant 或 row 作为 metric label。

新的确定性故障回归在 2,000 行事务和持续写入期间反复终止 `supabase_realtime_admin` 连接，随后执行 leader 强杀/恢复和 PostgreSQL 停机/恢复。测试捕获到授权失败，并最终投递全部 3,123 个已提交 ID，缺失 0，产生 129 次预期重放重复；写恢复耗时 0.628 秒，最大采样 slot lag 为 656,000 字节。随后五分钟正常混合负载向两个订阅者各投递 1,494/1,494 个 ID，缺失、重复、操作错误、客户端错误和 queue overflow 均为 0；CDC p99 分别为 29.40 ms 和 34.53 ms。

### 6. Soak

更早的一轮 soak 已采集约 4 小时检查点，但由于可执行代码发生修复而被停止；其检查点保留在 `artifacts/production-tests/20260920T031341Z/soak-before-optimizations.checkpoints.jsonl`，不能作为验收证据。

第一轮 `20260920T084748Z` 已完整运行 24 小时，但因两个订阅者分别缺失 3 个和 1 个 CDC ID 而整体失败。其稳定性评估在预热后 23 小时内通过全部阈值，因此这是投递正确性失败，不是资源增长失败。最终报告保留在：

```text
artifacts/production-tests/20260920T084748Z/soak.json
```

第二轮 `20260921T114925Z` 也已完成：86,399 个预期 ID 中两个订阅者分别缺失 1 个和 3 个，但稳定性仍通过。预热后的 23 小时窗口中，RSS 斜率约 2.35 MiB/小时、goroutine 斜率 0.013/小时、数据库连接斜率 -0.009/小时、metric series 斜率近似为 0、最大 slot lag 998,880 字节、Presence 最多 2 行。最终报告为：

```text
artifacts/production-tests/20260921T114925Z/soak.json
```

投递确认修复后，容器 `go-realtime-load-soak-20260922T155300Z` 的复跑在产生 121 个检查点后被主动停止，不能作为验收证据。最后一个检查点中，owner 节点 `load-a` 已 decode 并持久化 7,260 个变更，但 `rls_visible=7259`、`rls_hidden=1`；使用相同 claims 的延迟节点 `load-b` 投递了全部 7,260 个变更。稳定后的 45 分钟 source/relay SQL 对比为精确的 2,690/2,690，缺失和重复均为 0。这把剩余缺口定位在 durable relay 之后、owner 侧立即执行的 RLS 查询内。证据和停止边界记录在：

```text
artifacts/production-tests/20260922T155300Z/ABORTED.md
```

后续修复仅对首次隐藏的行在 2 ms 和 8 ms 后使用同一 PostgreSQL RLS 查询复查。随后 15 分钟、100 Hz 的 CDC 诊断中，两个订阅者都收到全部 89,394 个 workload expected ID，缺失和重复均为 0；包含 barrier 的 source 与 durable relay 精确为 89,395/89,395，CDC 失败阶段均为 0，节点也没有错误日志。该诊断在加入 stage-specific harness 错误记录前出现 1 次非 CDC 混合操作错误，因此整体结果仍为 false；它只能作为 CDC 定位证据，不能冒充完整混合负载通过。之后的完整短时套件已通过，保存在 `artifacts/production-tests/20260922-rls-retry-regression/`。

重置负载环境还在最终 soak 前暴露了两个启动/测试顺序缺陷：PostgreSQL healthcheck 会误接受镜像的临时 Unix-socket 初始化 server；并发控制库迁移也会在 PostgreSQL 创建隐式 table type 时竞态。现在 Compose 改用 TCP readiness，控制库 bootstrap 在按 schema 的事务 advisory lock 下原子执行，cluster test 也自行创建 fixture。空卷双节点并发启动、`make cluster-test`、`make docker-test` 和 `make verify` 均通过。最终回归位于 `artifacts/production-tests/20260922-final-regression/`：混合负载两个订阅者均为 1,492/1,492、操作错误为 0；故障序列中 3,119/3,119 个已确认 ID 全部交付、缺失 0。第一次仅产生一个 checkpoint 的尝试因继承故障测试累计计数而被丢弃，边界记录于 `artifacts/production-tests/20260922T182300Z/ABORTED.md`。

干净的 24 小时 post-RLS 复跑已在容器 `go-realtime-load-soak-20260922T184252Z` 中完成（exit 0）；启动前已确认两个节点的 CDC 指标族、durable event/presence 表均为 0。它每分钟写入一个资源检查点：

```text
artifacts/production-tests/20260922T184252Z/soak.json.checkpoints.jsonl
```

最终 `soak.json` 记录完整 `24h0m0s`：插入/预期 ID 均为 86,400，缺失为 `[0, 0]`，两个订阅者的唯一 ID 均为 86,400，订阅者重复和操作错误均为 0。退出后对保留窗口的 SQL 比对也得到 source 3,572、durable relay 3,572，缺失、额外和重复均为 0。harness 提交最终 CDC barrier，等待两个有序订阅流均到达 barrier，再比较精确 expected-ID 集合，并同时记录 CDC stage 计数。它记录到 2 次 RLS retry/recovery，最终 RLS-hidden 为 0；authorization、enqueue、rate-limit 及 relay-persist 错误均为 0。

runner 忽略第一个小时的预热。预热后稳定性 gate 对 `22h59m59s` 内 1,381 个样本判定通过：RSS 斜率 2.39 MiB/小时（上限 10）、goroutine 0.017/小时（上限 5）、数据库连接 -0.007/小时（上限 1）、metric series 1.662/小时（上限 2）、cluster event 行 -0.008/小时（上限 500）。replication-slot lag 峰值为 1,547,280 bytes（上限 64 MiB），Presence 最高为 2 行（上限 100）。一次未认证 `/metrics` 403 请求导致 route-series 一次性增加，最终为 675 个 series；评价期斜率仍低于 gate。持续写入必然生成 WAL，因此其 463,512,820 bytes/小时按速率报告，而不按泄漏处理。

监控命令：

```bash
docker ps --filter name=go-realtime-load-soak-20260922T184252Z
docker logs --tail 100 go-realtime-load-soak-20260922T184252Z
wc -l artifacts/production-tests/20260922T184252Z/soak.json.checkpoints.jsonl
```

完成报告确认该本地配置中的 RSS、goroutine、连接数、event/presence 表、replication-slot lag、错误计数和 metrics cardinality 均有界。

## 校验与复现

当前源码已通过 `make verify`，包括单元测试、race detector、`go vet` 和 `govulncheck`，未发现已知可达漏洞；同时通过 `make cluster-test` 和 `make docker-test`，覆盖加密控制 RPC、跨节点 transport、Broadcast/Presence、CDC placement/failover/rebalance、全局 quota、自有状态 reconciliation、无通知持久事件重放、崩溃节点清理、共享协议行为、授权故障和 CDC RLS。

```bash
# 依次执行容量、混合、慢消费者、重连和 CDC 场景。
make production-test

# 前台 24 小时 soak，或短时驱动 smoke。
make production-soak
SOAK_DURATION=5m make production-soak

# 后台独立 24 小时运行。
make production-soak-detached
```

单个场景可用 `-output` 保存 JSON 证据：

```bash
GOTOOLCHAIN=auto GOPATH=/tmp/go-realtime-gopath \
GOCACHE=/tmp/go-realtime-cache GOMODCACHE=/tmp/go-realtime-modcache \
go run ./test/production -scenario reconnect \
  -output artifacts/production-tests/manual/reconnect.json
```

## 生产前必须完成

1. 在生产同等实例规格和真实 TLS/ingress、网络路径下复现已完成的本地精确 ID soak、容量、重连、慢消费者及 CDC 故障测试。
2. 对当前双节点规格明确配置 1000 连接的暂定上限及 admission limit；只有生产形态阶梯测试仍有至少 30% 余量时才提高。
3. 所有 CDC 消费者必须使用幂等键或等效去重，并对 replay/duplicate 比率告警。
4. 明确 join 与投递 SLO，尤其要纳入故障恢复清空 replay backlog 时测得的 CDC p99 15.55 秒。
