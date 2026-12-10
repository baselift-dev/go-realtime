# Go Realtime

[English](README.md)

Go Realtime 是 [Supabase Realtime](https://github.com/supabase/realtime) 的 Go 兼容重写。目标是让现有 Supabase Realtime 客户端无需修改应用代码，即可继续使用租户 API、Phoenix 传输协议、Broadcast、Presence、PostgreSQL Changes、数据库 Broadcast 和 replay，同时获得更小的 Go 运行时。

本项目明确固定兼容基线：

- 源码：[supabase/realtime](https://github.com/supabase/realtime)，提交 `c0fd939282bfe5a810d2c107957b9d2947315b5d`，标签 `v2.111.1`；
- 运行镜像：`supabase/realtime:v2.111.1`；
- 镜像摘要：`sha256:5bfaaf0dc0557f5f47207fd28f8b97db142bb9352dd858233b6e5e78c1009ff5`。

当前版本是针对该基线、具备较强客户端协议兼容性的构建，但不能无条件替代所有原生运维部署。完整证据和剩余差异见[兼容性矩阵](docs/COMPATIBILITY.zh-CN.md)。

## 背景与范围

Supabase Realtime 不只是一个 WebSocket 服务，它还包含公开 Phoenix 协议、租户管理、PostgreSQL 逻辑复制与 RLS、分布式频道协调、数据库迁移，以及较大的 BEAM/Phoenix 运维体系。因此，本项目将兼容性拆分为以下独立契约：

1. HTTP 路由和响应行为；
2. Phoenix V1/V2 文本与二进制帧；
3. 租户/JWT/JWKS 鉴权与限额；
4. Broadcast、Presence、PostgreSQL Changes、RLS 与 replay 语义；
5. 控制库和租户库 schema/迁移；
6. 多节点投递、故障恢复与资源协调；
7. metrics、生命周期和部署行为。

只有固定原生镜像或源码派生 schema 的可执行证据通过后，项目才会声明对应能力兼容。

## 当前实现

以下路径已实现并测试：

- 基于 Host 的多租户、原生形状的 `_realtime.tenants` / `_realtime.extensions` 存储、感知 master region 的控制库只读 replica，以及加密的 master-region 控制写 RPC；
- 原生兼容的 AES-128-ECB/PKCS#7 密钥表示；
- 租户 Admin CRUD、reload、shutdown、精确六字段 idle/active health、ping、OpenAPI、Swagger UI 和严格 Bearer 鉴权 metrics；
- 原生 home、status、Inspector、租户/功能开关管理和 dashboard 诊断 URL，包括只读 SQL Inspector、敏感字段遮蔽的 tenant/migration/node/process 页面、Basic Auth、Cloudflare ZTA 验证、CSRF 防护和原生 dashboard 跳转；
- HMAC/JWK 租户 JWT、Admin 密钥轮换和 blocklist、access-token refresh、私有读取权限撤销、频道 token 过期定时器和 `JWT_CLAIM_VALIDATORS`；
- Phoenix V1/V2 JSON WebSocket、V2 二进制帧、heartbeat、join/leave 和 Phoenix long-poll；
- 公有/私有 WebSocket 与 HTTP Broadcast、`ack`/`self`、二进制 user Broadcast、CORS、大小/速率校验、批量原子校验，以及原生单条 Broadcast 的 RLS/错误分类；
- Presence state、track/update/untrack、diff、私有频道 RLS、客户端限额、跨节点恢复和宕机节点清理；
- 基于真实逻辑复制的 PostgreSQL Changes、类型化过滤器、选列、多订阅 ID、列权限、JWT claims RLS、schema/publication 演进、超大记录 413、replica identity、有界大事务分块、独立数据库事件限流、INSERT/UPDATE/DELETE payload，以及原生一致的 TRUNCATE 抑制；
- 基于 `realtime.send` / `realtime.send_binary` 的 JSON/二进制数据库 Broadcast，包括原生分区表、PostgreSQL 规范 JSON 文本、message-ID metadata、私有 replay、live/replay 去重及 payload/速率准入；
- 源码派生的 `v2.111.1` 最终租户 schema、全部 76 个基线迁移版本、由 feature flag 控制的 `supabase_realtime_admin` 迁移、日分区、grant、函数、索引、RLS、publication 和有界 janitor；
- 通过 PostgreSQL 实现的 Go-to-Go 分布式 Broadcast、Presence、long-poll 路由、全局连接/速率协调、原生默认/自定义 tenant-region CDC 放置、持久故障转移和周期 rebalancing；
- 原生核心频道 metrics 名称、全节点/region 收集、可配置鉴权/压缩 metrics push、非活跃租户标签清理、request-ID 传播，以及 Go/process/HTTP 诊断指标。

同一套黑盒测试已经分别通过 Go 容器、固定原生容器，以及连接到固定原生实例所迁移数据库的 Go 二进制。双节点 Go 故障测试验证加密非 master 写入、将 CDC 放到映射 region、kill owner 后由存活节点继续投递，并在首选 region 恢复后验证回迁。

## 架构

```text
Supabase 客户端 / HTTP 调用方
              |
              v
       Go HTTP + Phoenix 传输层
          |        |         |
          |        |         +-- 本地频道 Hub
          |        +------------ JWT/JWKS、RLS、限额
          +--------------------- 租户 Admin API
              |                         |
              v                         v
       控制 PostgreSQL               租户 PostgreSQL
       _realtime tenants             realtime.messages
       集群总线/租约                 原生 v2.111.1 schema
       Presence 成员关系             pgoutput CDC slot
              ^                         |
              +------ Go 节点协调 ------+
```

租户 ID 取 Host 第一个标签，例如 `tenant-one.localhost`。单节点模式使用内存快速路径。启用 `CLUSTER_ENABLED=true` 后，Go 节点通过控制 PostgreSQL 协调成员关系、Presence、全局 reservation 和事件。普通跨节点 Broadcast 使用有界队列和批量通知；CDC、Presence 与 long-poll RPC 保持同步路径。

## 兼容性摘要

| 领域 | 当前状态 | 重要边界 |
|---|---|---|
| Phoenix 客户端协议 | 已通过差分验证 | V1/V2 WebSocket、long-poll 与 V2 二进制通过共享测试；覆盖 V1 输出/ref 形状、空 long-poll 超时、V1/V2 leave、重复 join、畸形文本，以及支持的入站二进制布局全部截断 header/字段越界/server-only type 后的连接存活、JWT/replay 错误和无效 refresh 的 topic 级关闭；合法最大长度与 close code 组合仍未穷举。 |
| Broadcast 与 Presence | 已通过差分验证；Go 双节点已验证 | 私有鉴权已覆盖原生形状的容量不足、数据库不可用和队列耗尽错误；Go 集群协议不能与原生 Erlang 节点互通；Presence 使用 PostgreSQL 成员表，而非 Phoenix Tracker CRDT 内部实现。 |
| PostgreSQL Changes / RLS | 已通过差分验证 | Go 流式读取 `pgoutput`，原生轮询临时 `wal2json` slot；公开 payload 已对齐，内部机制与 telemetry 不同。 |
| 租户 Admin API | 核心 CRUD/生命周期已差分验证 | 所有校验错误 body 和 feature flag 组合尚未穷举。 |
| 租户库 schema | 已验证固定基线 | 新库记录 76 个基线版本；全局或租户 `use_supabase_realtime_admin=true` 会执行并记录可选的第 77 个迁移；未知/更新/不完整原生 schema 会按只检查策略拒绝修改。 |
| 原生数据库复用 | 已对测试夹具进行差分验证 | 不能证明任意历史或未来 schema 都能升级或回滚。 |
| OpenAPI 与 metrics | 核心契约及 Go 集群收集已验证 | OpenAPI 使用固定原生文档；核心指标、全节点/region 收集、metrics pusher 和租户 billing 聚合日志可用，BEAM/Phoenix/gen_rpc 指标和完整原生标签仍有差异。 |
| 运维 UI/集成 | Go 功能替代已实现，URL 与本地集成契约已验证 | home/status/Inspector/Admin、只读 SQL Inspector、遮蔽诊断、Basic Auth、Cloudflare ZTA 验证、OTLP tracing 和原生协议 Logflare 批次可用；未复制 HTML/LiveView wire protocol 和 BEAM 内部机制，ZTA、OTLP、Logflare 目前使用 mock provider 而非生产服务。 |
| 配置 | 兼容子集 | 客户端、数据库、安全、限额、janitor、metrics pusher、控制库 primary/replica/RPC、CDC region mapping/rebalance、Dashboard Basic Auth 和 `CF_TEAM_DOMAIN` ZTA 已覆盖；BEAM、libcluster、gen_rpc socket 和云厂商变量不是一一映射。 |

切换生产流量前，请阅读[完整兼容性矩阵](docs/COMPATIBILITY.zh-CN.md)。

## 快速启动

需要 Docker Compose。直接构建需要 Go 1.26.8，以及开启 `wal_level=logical` 的 PostgreSQL。

```bash
docker compose up -d --build postgres realtime
docker compose --profile test run --rm --build test-runner
```

默认开发端点：

- Go Realtime：`http://localhost:14000`
- 租户 WebSocket：`ws://tenant-one.localhost:14000/socket/websocket`
- 租户 long-poll：`http://tenant-one.localhost:14000/socket/longpoll`
- PostgreSQL：`localhost:25432`

E2E runner 会创建或更新 `tenant-one` 开发租户并创建测试表。不要把它指向生产数据库。

## 验证

运行静态和并发检查：

```bash
make verify
```

运行 Go Docker 契约、同一套原生契约、原生数据库复用、迁移测试和双节点故障测试：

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

截至 2026-09-13，上述 gate 均通过。`make verify` 包含测试、race detector、vet 和固定版本 `govulncheck`；当前漏洞库对最终源码图未发现已知可达漏洞。共享测试覆盖 request-ID 优先级、严格 Admin/metrics Bearer 鉴权、精确 idle/active tenant health、运维 URL/Basic Auth/dashboard 跳转、OpenAPI/核心 metrics、HS/RS/ES/Ed25519 JWT/JWK 行为和固定运行时对 Ed448 的拒绝、V1/V2 WebSocket 与 long-poll（含 CORS/错误恢复）、token 过期和 refresh 权限撤销、协议/频道生命周期及畸形二进制帧后存活、二进制 Broadcast、authenticated/anon 私有频道 RLS、撤销 grant、精确查询取消/缺失分区/数据库不可用/连接限流错误、租户数据库容量 HTTP/WS 错误、真实 `db_pool=1` 授权队列耗尽、随后滚动 30 秒错误窗口拒绝及恢复，以及拒绝写入 reply、Presence、HTTP/数据库 Broadcast 的 payload/速率准入、replay、类型化 CDC filter、选列、多 ID、claims RLS、超大记录 413、TRUNCATE 抑制、unchanged TOAST、schema/publication 演进、replica identity、在 `poll_max_changes=25` 下分块的 40 行事务，以及独立 PostgreSQL Changes 限流。Go-only gate 另覆盖 pool size 为 1 时实际存在的标记控制库只读 replica 连接；master 缺失时 fail-closed 的加密 tenant/feature-flag 写入；映射 CDC 放置、崩溃接管和首选 region 回迁；只读/遮蔽 SQL 诊断；拒绝过期 token 的模拟 provider Cloudflare ZTA；CSRF 与持久化 feature flag；可选 Admin 迁移；全节点/region metrics；鉴权/gzip metrics push；OTLP 压缩、header、传播与 span 属性；以及原生协议 Logflare 和 billing 聚合。

## 性能快照

每个 20 客户端场景在同一台 8 vCPU 开发机上顺序运行 7 次，每个 2 客户端场景重新运行 3 次。表中为各指标中位数，所有样本均完整收到预期消息。

| 场景 | 运行时 | 投递/秒 | Join | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|---:|
| 2 客户端、5,000 条消息 | Go 单节点 | 29,025 | 31.51 ms | 46.42 ms | 73.26 ms | 75.88 ms |
| 2 客户端、5,000 条消息 | 原生单节点 | 21,142 | 12.91 ms | 73.33 ms | 122.46 ms | 125.10 ms |
| 20 客户端、2,000 条消息 / 38,000 次投递 | Go 单节点 | 94,348 | 80.64 ms | 133.03 ms | 265.12 ms | 307.78 ms |
| 相同 20 客户端负载 | 原生单节点 | 83,684 | 107.07 ms | 194.18 ms | 340.83 ms | 351.54 ms |
| 相同 20 客户端负载 | Go 双节点 | 89,215 | 203.94 ms | 172.04 ms | 292.39 ms | 348.18 ms |

在这些样本中，Go 单节点在 2 客户端和 20 客户端时投递吞吐分别高 37.3% 和 12.7%。2 客户端时 Go p50/p95/p99 分别低 36.7%/40.2%/39.3%，但顺序 join 高 144.1%。20 客户端时 Go p50/p95/p99 分别低 31.5%/22.2%/12.4%，join 低 24.7%。Go 双节点投递吞吐比 Go 单节点低 5.4%，p50/p95/p99 分别高 29.3%/10.3%/13.1%，顺序 join 高 152.9%。Join 波动尤其明显，且只测公有频道顺序连接/加入；这些短突发比例都不是容量结论。

测量时 Go 镜像为 36,595,438 字节，原生为 347,983,451 字节。重启后 3 次空闲 `docker stats` 样本的中位数为 Go 5.562 MiB/13 PIDs、原生 198.6 MiB/40 PIDs；Go 样本包含一个单连接控制库只读 replica pool。这些只是开发机突发测试和单点采样，不能代表容量或 SLO。原始样本、方法和限制见[性能报告](docs/PERFORMANCE.zh-CN.md)。

## 全栈功能对比与 10 小时 soak（对照 Realtime v2.111.1，2026-11）

**环境。** 在一台共享的 16 vCPU / 30 GiB 主机上用两套 Docker Compose 栈服务同样的两个项目、同样的网关路由（`/p/<项目>/{auth,rest,storage,realtime,functions}/v1`）：一套由 Go 组件构成，一套由上游镜像构成（GoTrue v2.189.0、PostgREST v12.2.3、storage-api 1.73.0、Realtime v2.111.1、edge-runtime v1.76.2；上游只支持单项目的组件每项目一个进程）。两套栈使用同一个 PostgreSQL 镜像（supabase/postgres 17.6.1）、同一份租户初始化和测试数据、同样的按项目派生的 JWT 密钥。功能套件每项目 331 项检查（supabase-js 2.108、原始 HTTP 与 WebSocket、AWS S3 SDK、TUS 1.0.0），在 10 小时 soak 之前、期间每 30 分钟、之后各跑一遍；每项检查记录一份观察值（状态码、错误码、响应结构），逐项对比两套栈。Soak 对两套栈施加相同的闭环负载（每套约 340 次操作/秒、共 1,220 万次：REST 增删改查与 RPC、Storage 上传/下载/签名地址/删除、回调 REST 的函数、Realtime 变更事件与广播，以及约每 10 秒轮一遍其余接口）。下文延迟为经网关的客户端侧数值，未注明处为 p50，两个项目合计。

**功能。** 每项目 24 项 Realtime 检查：原始套接字上的 1.0.0 协议加入与心跳、2.0.0 数组帧、无 API key 时拒绝、带确认的广播、`self`、事件过滤与 100 KiB 消息、Presence 的 track/sync/join/leave 与每客户端 30 秒 5 次的限制、`postgres_changes` 的 INSERT/UPDATE/DELETE 与 `eq`/`neq`/`gt`/`gte`/`lt`/`lte`/`in` 过滤及同一频道多绑定、RLS 隐藏他人的行、不在 publication 里的表、私有频道（所有者可加入，他人与匿名被拒；授权用户之间的广播与 Presence）、数据库侧的 `realtime.send` 与 `realtime.broadcast_changes`、HTTP 广播接口（含 supabase-js 未订阅时的 `send()`、非法请求体、缺少凭证、私有主题）、`setAuth` 换令牌后频道存活，以及租户管理接口。24 项全部通过，观察值与上游逐项一致。两个租户库放在同一个 PostgreSQL 实例时，上游的数据库广播只对第一个租户可用（槽名是 `supabase_realtime_messages_replication_slot_` 加节点级后缀，同一节点上所有租户相同，第二个租户的流以 `replication_slot_in_use` 失败）；本实现每租户一个持久槽，两个租户都通过。

**性能。** 10 小时内 1,187,733 个变更事件（每项目 3 个订阅者）、71,982 条每秒广播、4,426 遍私有与 HTTP 广播以及 1,475 轮 Presence（上游栈 6,200 与 2,066）：

| 指标 | go-realtime | Realtime v2.111.1 |
|---|---:|---:|
| 变更事件 提交→送达 p50（每小时） | 2.0 ms | 182–188 ms |
| …… p95 | 5.0 ms | 513–518 ms |
| …… 最差一分钟 p99 | 18 ms | 555 ms |
| 事件早于插入的 HTTP 响应到达 | 0.17% | ≈0% |
| 每秒广播 p50 / p95 | 1 / 1–2 ms | 1 / 2 ms |
| 私有频道广播 p50 | 0.56 ms | 0.73 ms |
| HTTP 广播接口到订阅者 p50 | 2.2 ms | 2.8 ms |
| Presence track → 对方收到 join p50 | 2.0 ms | 1.9 ms |
| 第二张表的 INSERT / UPDATE / DELETE（含 REST 调用）p50 | 6.1 / 5.9 / 5.0 ms | 193 / 199 / 205 ms |
| CPU（单核 = 100%） | 8.2% | 4.1% |
| 内存 | 41 → 44 MiB | 226 → 239 MiB |

上游的变更事件延迟是设计使然（每 100 ms 轮询一次临时的 wal2json 槽）；本实现从持久槽流式读取 pgoutput。10 小时里：丢失事件 0、流重置 0、限流 0、槽滞后最大 0.2 MB，可见性重查 2,345 次（其中 777 次是提交可见晚于解码的窄窗口），全部由重试解决，进程常驻内存 42 → 40 MiB，goroutine 始终 59 个。

## 生产就绪状态

本地双节点 gate 已通过；此前两轮完整 24 小时任务在资源稳定性均通过的情况下仍暴露了稀疏 CDC 投递缺口。现在订阅授权/过滤失败会传播回 logical-replication owner 和持久化 cluster bus：owner 会保留 WAL 供重放，remote event 也只有在 handler 成功后才进入去重集合。新增固定 cardinality 的 stage 指标，可区分 decode、relay、授权、限流、入队和失败阶段。这些指标随后定位出一次 owner 侧可见性竞态；现在只对立即 RLS 查询中首次隐藏的行，使用新的 READ COMMITTED statement snapshot 复查两次，而每次仍由 PostgreSQL 执行相同的租户策略。

最终 RLS 修复回归在 2,000 行事务、持续写入、leader 强杀/恢复和 PostgreSQL 中断之外，反复终止租户授权连接；最终 3,119/3,119 个已提交 ID 全部送达，缺失 0，并产生 154 次符合 at-least-once 契约的重复。五分钟正常混合负载中，两个订阅者均收到 1,492/1,492 个 ID，缺失、重复和操作错误均为 0；空卷双节点并发启动、Docker 集群和共享 E2E gate 也全部通过。最终干净的 24 小时精确 ID 复跑向两个订阅者各交付 86,400/86,400 个唯一 CDC ID，缺失、重复、操作错误和稳定性违规均为 0。生产形态 TLS/ingress 和 SLO 测试仍是生产批准的必要条件。完整证据与边界见[生产就绪报告](docs/PRODUCTION_READINESS.zh-CN.md)。

## 配置

必需变量：

| 变量 | 用途 |
|---|---|
| `DATABASE_URL`，或 `DB_HOST`、`DB_PORT`、`DB_USER`、`DB_PASSWORD`、`DB_NAME` | 控制 PostgreSQL |
| `DB_SCHEMA` | 控制 schema，默认 `_realtime` |
| `DB_ENC_KEY` | 可选的 16 字节原生兼容加密密钥 |
| `API_JWT_SECRET` | Admin API 密钥；`API_JWT_SECRET_NEXT` 支持轮换 |
| `METRICS_JWT_SECRET` | metrics 端点密钥 |

控制库还支持原生 `DB_SSL`、`DB_SSL_CA_CERT`、`DB_IP_VERSION=ipv4|ipv6`、`DB_AFTER_CONNECT_QUERY`、`DB_POOL_SIZE`、`DB_REPLICA_POOL_SIZE`、`DB_MASTER_REGION`、主 `DB_REPLICA_HOST` 及旧区域变量 `DB_HOST_REPLICA_FRA|IAD|SIN|SJC`；`DB_SSLMODE` 保留为 pgx override。非 master region 的 tenant/feature-flag/SQL-Inspector 读取走 `application_name=supabase_mt_realtime_ro` 的 replica pool。启用集群时，tenant、feature-flag 和 migration-count 写入使用 `RPC_TIMEOUT`（默认 30 秒）并定向到一个存活 master-region 节点；PostgreSQL 总线中的凭据使用由 `DB_ENC_KEY` 派生的 AES-GCM 密钥加密，未配置时回退共享 Admin secret。Docker 验证 replica 路由和 master fail-closed 选择；独立节点仍直接写 primary。

安全与协议配置包括 `API_TOKEN_BLOCKLIST`、`METRICS_TOKEN_BLOCKLIST`、`JWT_CLAIM_VALIDATORS`、`MAX_HEADER_LENGTH`（默认 4096）、`MAX_CONNECTIONS`（默认 1000）、`WEBSOCKET_MAX_FRAME_SIZE`、`WEBSOCKET_HEARTBEAT_TIMEOUT_MS`、`WEBSOCKET_OUTGOING_QUEUE_SIZE` 和 `SHUTDOWN_TIMEOUT_MS`。

Dashboard 配置为 `DASHBOARD_AUTH=basic_auth`、`DASHBOARD_USER` 和 `DASHBOARD_PASSWORD`。与原生一样，未提供 Basic Auth 凭据时会在启动时随机生成。`DASHBOARD_AUTH=zta` 要求 `CF_TEAM_DOMAIN`；Go 会验证 team issuer 和缓存证书，直接处理 service token，并通过 Cloudflare identity endpoint 解析用户 token。该路径已有模拟 provider 单元测试，但尚未连接真实 Cloudflare tenant。

租户默认值包括 `TENANT_MAX_CONCURRENT_USERS`、`TENANT_MAX_EVENTS_PER_SECOND`、`TENANT_MAX_PRESENCE_EVENTS_PER_SECOND`、`TENANT_MAX_PAYLOAD_SIZE_IN_KB`、`TENANT_MAX_BYTES_PER_SECOND`、`TENANT_MAX_CHANNELS_PER_CLIENT`、`TENANT_MAX_JOINS_PER_SECOND`、`CLIENT_PRESENCE_MAX_CALLS` 和 `CLIENT_PRESENCE_WINDOW_MS`。

集群配置为 `CLUSTER_ENABLED`、`CLUSTER_HEARTBEAT_INTERVAL_MS`、`CLUSTER_NODE_TIMEOUT_MS`、`RPC_TIMEOUT`、`METRICS_RPC_TIMEOUT_IN_MS`、`REGION_MAPPING` 和 `REBALANCE_CHECK_INTERVAL_IN_MS`（原生默认 10 分钟）。所有 Go 节点必须共享同一个控制数据库/schema 和 RPC 加密材料。未设置 `REGION_MAPPING` 时使用固定原生 AWS-to-Realtime 映射表；显式 JSON 对象会整体替换它。`/metrics` 汇总存活 Go 节点，`/metrics/{region}` 按心跳 region 选择节点；Go 集群仍不能加入原生 Erlang 集群。

Metrics push 配置为 `METRICS_PUSHER_ENABLED`、`METRICS_PUSHER_URL`、`METRICS_PUSHER_USER`、`METRICS_PUSHER_AUTH`、`METRICS_PUSHER_COMPRESS`、`METRICS_PUSHER_EXTRA_LABELS`、`METRICS_PUSHER_INTERVAL_MS` 和 `METRICS_PUSHER_TIMEOUT_MS`。与原生一样，每个周期分别发送 global 和 tenant Prometheus 文本；Basic Auth、gzip 和重复的 `extra_label` 查询参数均可配置。`METRICS_CLEANER_SCHEDULE_TIMER_IN_MS` 控制非活跃租户指标清理周期；本地和存活集群连接都消失 10 分钟后删除该租户标签。

日志配置为 `LOG_LEVEL`、`LOGS_ENGINE=logflare`、`LOGFLARE_LOGGER_BACKEND_URL`、`LOGFLARE_API_KEY` 和 `LOGFLARE_SOURCE_ID`。Logflare 模式使用固定原生 backend 的 `/logs/elixir/logger`、`x-api-key`、`application/bert` 及 External Term/BERT 批次契约；每 50 条或 1 秒发送，队列上限 10,000 条，并对网络错误/5xx 重试。租户连接和事件每 5 秒以原生 `Billing metrics: ...` 名称输出聚合日志。默认 logger 在本地输出结构化 JSON。

Tracing 通过标准 `OTEL_TRACES_EXPORTER` 开关启用，并与原生一样默认不配置 exporter。`otlp` 支持 `http/protobuf` 和 `grpc`，也支持 `console`；标准 OTLP endpoint/header/compression、`OTEL_SERVICE_NAME`、`OTEL_RESOURCE_ATTRIBUTES`、W3C trace/baggage、常用 `OTEL_TRACES_SAMPLER` 及 `OTEL_BSP_*` 参数均已接线。HTTP span 带 route、`request_id` 和解析成功的 `external_id` 属性。

Janitor 配置为 `RUN_JANITOR`、`JANITOR_RUN_AFTER_IN_MS`、`JANITOR_SCHEDULE_TIMER_IN_MS`、`JANITOR_SCHEDULE_RANDOMIZE` 和 `JANITOR_MAX_CHILDREN`。

租户 PostgreSQL 连接使用原生风格的 `postgres_cdc_rls` extension settings。租户查询和逻辑复制优先使用 `db_user_realtime` / `db_pass_realtime`，schema 和 publication 管理由 `db_user` / `db_password` 完成。`db_pool`、`subs_pool_size` 和 `db_queue_target` 控制授权容量及 checkout 时间。同时接受 `ssl_enforced` 和旧版 `ssl` 标志。

## 公开路由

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
- `GET /metrics` 和 `GET /metrics/{region}`
- `GET /api/openapi`
- `GET /swaggerui/`
- `GET /`、`/status`、`/inspector` 和 `/inspector/new`
- 使用 Dashboard Basic Auth 的 `GET /admin/tenants` 和 `GET|POST /admin/feature-flags`
- `GET /admin/dashboard`（跳转到 `/admin/dashboard/home`）和诊断子页面

## 数据库安全

- 全新租户库会安装固定最终 schema，并记录 76 个基线迁移版本。启用全局 `use_supabase_realtime_admin`，或设置其租户布尔 override，会执行源码派生的可选迁移并记录为第 77 个版本。
- Schema 安装使用 `db_user`；运行时查询、旧 Go schema 维护和滚动分区维护使用 `db_user_realtime`。具备精确 76 或 77 个原生版本的数据库均可复用。
- 旧版 Go schema 可以继续使用，但不会伪造原生迁移完成状态。
- 未知、更新或不完整的原生 schema 会在不修改数据库的情况下被拒绝。
- 不要假设本服务处理过的数据库可以直接切换到更旧的原生镜像。必须基于克隆库演练升级和回滚，并保留物理备份。
- Go 使用原生命名的 `supabase_realtime_messages_publication` 承载数据库 Broadcast，并通过独立的 `{configured_slot}_go` 持久 `pgoutput` slot 进行选举后的 CDC/Broadcast stream 与故障转移。空闲期后的第一个订阅会推进 slot，最后一个集群订阅离开时也会尽力推进。必须监控 slot lag 和 WAL 保留量。
- CDC 在 leader 故障时优先保证不丢失。若进程在已投递完整事务、但尚未持久确认其 LSN 的窗口内崩溃，该事务可能被重新投递，因此消费端必须能够容忍重复 change event。

## 已知生产边界

- Go 集群总线由 PostgreSQL 支撑，不能与原生 Phoenix PubSub/gen_rpc 集群互通。
- 普通集群 Broadcast 通过容量 65,536 的有界队列，最多 256 条批处理，属于 best-effort。事件入队后、数据库通知前节点崩溃，可能丢失这部分队列中的广播，这与瞬时 PubSub 契约一致。
- 单节点 event/Presence/database-change 准入使用原生风格的 5 秒滚动 bucket；集群全局限流使用 5 秒固定 bucket 的有界租约，不会超过配置上限，但边界形状并不等于原生滚动平均，未使用租约也可能保守拒绝容量。
- 直接授权 checkout 耗尽、精确 HTTP/WS 错误、随后生效的滚动 30 秒授权错误短路，以及窗口到期后的恢复，均已在共享故障测试中与固定原生运行时对齐；原生 3 次错误/5 秒连接失败限流、精确 HTTP/WS 响应及恢复也已差分验证。
- 分布式 Presence 使用基于心跳的成员关系，而非 Phoenix Tracker CRDT；网络分区下的收敛语义不同。
- CDC 使用流式 `pgoutput` 和 Go 侧授权查询；原生 `v2.111.1` 的 PostgreSQL Changes 使用临时 `wal2json` 轮询和数据库侧订阅机制。Go 以 `poll_max_changes`（默认 100）和约 16 MiB 编码上限约束事务缓冲，可在 commit 前发出 chunk，但只确认 commit LSN，因此断连可能重放已发 chunk。公开测试 payload 一致；精确大记录计量、batch、运维和指标不完全相同。
- 固定 OpenAPI 文档会与后续原生版本发生漂移；Swagger UI 从 CDN 加载资源。
- 原生运维 URL 已有 Go 功能页面，包括浏览器 Inspector、持久化功能开关、只读 SQL Inspector、遮蔽敏感字段的 tenant/migration/node/process 诊断和 Cloudflare ZTA 验证。控制库 replica/write 路由和租户 CDC 放置/故障接管/rebalancing 已通过 Go PostgreSQL 总线实现；OTLP tracing、原生 BERT Logflare 批次和 billing 聚合日志通过 Docker mock-provider gate。不同于原生 gen_rpc 与 load-aware 节点选择，Go 使用加密总线 RPC 和确定性 tenant 选择；真实 provider topology 收敛、长网络分区、真实 Cloudflare/OTLP/Logflare 服务、精确 Phoenix LiveView UI、BEAM 内部机制和完整 PromEx 标签仍未验证或存在差异。固定源码含一个没有 active throttle-option call site 的休眠 tenant/channel 日志节流 primitive，Go 未复制该内部机制。
- 错误码/状态已对主要路径和畸形帧、topic、JWT claim/签名/过期、replay、重复 join、正常 leave、refresh 关闭的部分精确场景进行差分验证，但没有穷举所有畸形输入和数据库故障。
- 本地生产形态的容量、混合负载、慢消费者、重连风暴、CDC 故障、自有状态重建、通知空窗及修复后的 24 小时精确 ID soak gate 均已完成；最终 soak 向两个订阅者各交付 86,400/86,400 个唯一 CDC ID，缺失、重复和稳定性违规均为 0。开发机结果不能作为生产容量或 SLO 证据；仍需进行生产同等 TLS/ingress 验证。

## 文档

- [重写计划](REWRITE_PLAN.zh-CN.md)
- [兼容性矩阵](docs/COMPATIBILITY.zh-CN.md)
- [性能方法与结果](docs/PERFORMANCE.zh-CN.md)
- [安全审查](docs/SECURITY.zh-CN.md)
- [生产就绪测试报告](docs/PRODUCTION_READINESS.zh-CN.md)
- [English compatibility matrix](docs/COMPATIBILITY.md)
- [English performance report](docs/PERFORMANCE.md)
- [English security review](docs/SECURITY.md)
