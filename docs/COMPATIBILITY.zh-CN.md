# Supabase Realtime v2.111.1 兼容性

[English](COMPATIBILITY.md) · [中文 README](../README.zh-CN.md) · [性能报告](PERFORMANCE.zh-CN.md)

## 基线与证据等级

参考源码为 `/home/ec2-user/zhangjunzhao/realtime` 的 `c0fd939282bfe5a810d2c107957b9d2947315b5d`（`v2.111.1`）。运行时参考为 `supabase/realtime:v2.111.1`，registry digest 为 `sha256:5bfaaf0dc0557f5f47207fd28f8b97db142bb9352dd858233b6e5e78c1009ff5`。

状态含义：

- **已差分验证**：同一个黑盒客户端同时通过 Go 和固定原生容器。
- **Go 集群已验证**：双节点 Docker 测试已经证明该行为，但 Go/原生不能组成混合集群。
- **Schema 已验证**：源码派生预期和一次性数据库断言均通过。
- **已实现**：存在代码和单元测试证据，但原生黑盒矩阵未完整覆盖。
- **部分实现**：主路径存在，但重要边缘、运维或内部行为不同。
- **未实现**：没有等价行为。

“已差分验证”只适用于本文列出的测试用例，不表示所有 payload、PostgreSQL 类型、网络故障和原生配置都已证明相同。

## 功能矩阵

| 领域 | 状态 | 证据与剩余差异 |
|---|---|---|
| Host 多租户 | 已差分验证 | Host 第一个标签选择租户；控制记录、租户设置、本地 Hub、集群事件、限额和 CDC callback 都按租户隔离。代理/通配域部署组合未穷举。 |
| 租户 Admin CRUD | 已差分验证 | list/create-upsert/show/PUT/PATCH/delete、原生公开字段、首次创建时原生的 `name=external_id`、reload/shutdown、含集群 CDC 状态的精确六字段 idle/active health、403/404 均覆盖；所有 Ecto changeset body 和 feature flag 组合未逐字节测试。 |
| 原生控制库复用 | 已差分验证 | Go 使用固定原生实例的控制库/租户库完成共享 E2E；这是特定版本测试夹具证据。 |
| 控制库区域路由 | 已实现并通过 Docker 验证 | 已接线 `DB_MASTER_REGION`、主 `DB_REPLICA_HOST`、旧 FRA/IAD/SIN/SJC 映射及独立 primary/replica pool size。非 master region 的 list/get/feature flag/SQL Inspector 读取走标记为 `supabase_mt_realtime_ro` 的 pool。集群模式下 tenant、feature-flag 和 migration-count 写入选择一个存活 master-region 节点并使用加密请求/响应 RPC；Docker 证明 master 缺失时 fail-closed，启动后 create/update/delete 持久化。Go 使用 PostgreSQL 总线而非原生 gen_rpc，独立模式直接写 primary。 |
| 控制密钥表示 | 已实现 | AES-128-ECB、PKCS#7、base64 与原生存储一致，单元往返通过。 |
| 租户 JWT HMAC/JWKS | 已差分验证/部分实现 | 两个 Docker 运行时都接受 HS256/384/512、RS256/384/512、ES256/384/512 和原生命名的 Ed25519，并对 oct/RSA/EC/OKP key 执行精确 `kid` 选择。匹配 oct JWK 优先，只有找不到匹配 oct key 时 HS 才回退 `jwt_secret`；错误 asymmetric `kid`、oct 签名不匹配和原生不支持的 PS256 返回相同错误。虽然原生源码列出 Ed448，但固定 JOSE 运行时返回 `operation_not_supported`；符合 RFC 8032 的有效 Ed448 token 在原生与 Go 均得到相同 `JwtSignatureError`。特殊畸形 key 未穷举。 |
| JWT claim validator | 已实现 | 原生风格 `JWT_CLAIM_VALIDATORS` JSON 等值校验用于 Admin、metrics、HTTP Broadcast、WebSocket 和 long-poll；有接受/拒绝单元测试。 |
| Admin/metrics 轮换与 blocklist | 已差分验证/已实现 | Admin current/next secret、API/metrics token blocklist；共享测试证明原生严格要求精确 `Authorization: Bearer ` 前缀，拒绝 `apikey` 和小写 bearer，并接受 URI decode/去空白后的 token。原生仍有更多部署形态和可观测性 metadata。 |
| Dashboard 鉴权 | 已差分验证/已实现 | 相同 Go/原生路由上的 Basic Auth 拒绝和放行通过；未配置凭据时随机生成。Cloudflare ZTA 会验证标准 expiration/not-before claim、team issuer 和缓存的 RSA/ECDSA JWKS；有效 service-token claims 不调用 identity，用户 token 通过 assertion cookie 查询 identity。模拟 provider 测试会拒绝过期 user/service token，但尚未连接真实 Cloudflare tenant。 |
| Phoenix V1 JSON | 已差分验证 | WebSocket 与 long-poll 的 join/self-Broadcast/leave 在两端通过；Go 服务端 V1 输出与原生 serializer 一样不含 `join_ref`，且对 `phx_close` 这类没有自身 ref 的频道消息，将 join ref 映射到 V1 唯一的 `ref` 字段。 |
| Phoenix V2 JSON | 已差分验证 | heartbeat、join/leave、Broadcast、Presence、system、PostgreSQL Changes framing 通过；正常 leave 同时发送成功 `phx_reply` 和 topic `phx_close`；fastlane 事件使用空 `join_ref`，频道主动 push 保留 join ref。 |
| Phoenix 协议错误 | 已差分验证/部分实现 | 畸形文本以及空二进制帧、type-0/type-3 header 的每个截断前缀、每个声明字段越界、入站 server-only type 1/2/4、未知 type 和非法二进制 metadata JSON 后 socket 仍可用。空 topic、缺失 claims、畸形 JWT、错误签名、动态过期秒数、公开 replay 和畸形 replay 参数匹配已选原生 reason。重复 join 会为旧 join 发送 `phx_close`；无效 refresh 只为对应 topic 发送原生形状的 `system`/`phx_close`，其他频道保持可用。合法最大长度组合和全部 close code 尚未穷举。 |
| Phoenix V2 binary | 已差分验证/部分实现 | 客户端 type-3 user Broadcast 会以 type-4 帧投递，payload 逐字节一致、encoding 归一化，并像原生一样丢弃输入 metadata；客户端 type-0 Broadcast 对非空和空 payload 都投递 type-2 帧；JSON 与 octet-stream HTTP 单条 Broadcast 也投递 type 4。0/1/2/3/4 均有单测；空/截断/越界 header、全部 server-only 入站 type、未知 type 和非法 metadata 已差分验证为忽略且不关闭 socket；合法 255 字节字段边界尚未穷举。 |
| Phoenix long-poll | 已差分验证 | V1/V2 open/join/poll/Broadcast/leave、空轮询在原生超时窗口后返回内部 204，以及外层 `status`/`token`/`messages` 契约通过；CORS 预检 header、缺失 session 的 410、丢弃畸形消息后 session 仍可用，以及原生每次 POST 只处理一条消息的语义均已差分。Go 额外验证双节点无 sticky 的已有 V2 session 路由。超时竞争及其余畸形输入组合未穷举。 |
| WebSocket Broadcast | 已差分验证 | 公有 fanout、`ack`、`self`、payload 和 fastlane join-ref 行为通过；私有写入检查策略；只有 Broadcast/Presence、没有 PostgreSQL 扩展的租户不会启动必然失败的 CDC 重试 worker；投递仍为 best-effort。 |
| HTTP batch Broadcast | 已差分验证 | 鉴权、CORS、公有投递、message ID、整包/单消息限制、发送和限流前的全量校验；共享负向测试证明第二条非法时整批拒绝。 |
| HTTP single Broadcast | 已差分验证 | JSON、合法 JSON `null`、带 media-type 参数的二进制 octet-stream、Content-Type 错误及 binary type-4 输出通过共享套件。私有请求使用原生 INSERT-returning policy probe：撤销 SELECT 后，返回行同样受 SELECT grant/RLS 约束，因此频道 join 和 HTTP 写都会以 403 拒绝。真实 SQLSTATE 57014 查询取消、临时 detach 当前 messages 分区、不可达租户数据库、租户连接容量不足，以及 `db_pool=1` 的授权 checkout 超过 `db_queue_target`，均在两端返回匹配的原生 422/429 消息。授权错误 bucket 完成后会返回精确 429，直至滚动 30 秒窗口到期。3 次数据库启动失败同样会在一秒 bucket 完成后触发精确 HTTP/WS 连接限流响应，并在 5 秒窗口到期后恢复。共享原生/Go 故障测试已验证两条路径。数据库初始化及分布式 RPC 错误仍存在差异。 |
| 私有 Broadcast/Presence RLS | 已差分验证/已实现 | 共享 policy 已证明 authenticated 用户按 JWT `sub` 的 join 允许/拒绝、anon policy join 及 WebSocket/HTTP Broadcast/Presence、WebSocket 转发 header 允许/拒绝，以及 authenticated 私有 WebSocket/HTTP Broadcast 和 Presence。撤销 authenticated 对表的 SELECT grant 会拒绝新的私有 join 和 HTTP 写；gate 使用独立夹具管理员连接恢复权限。原生 schema 控制行夹具证明加密不可达数据库端口和连接容量不足时，两端私有 WebSocket 都返回精确 fail-closed reason，HTTP 也返回原生消息。私有 Broadcast 被拒时即使 `ack=true` 也保持 `noreply`，Presence 被拒则返回 error reply，与原生一致；service-role 私有 replay 会经过数据库 policy 路径而不是应用层绕过。查询取消和缺失当前分区已在 HTTP 单条 Broadcast 上差分验证，其余 WebSocket 时序/日志组合尚未穷举。 |
| 单节点 Presence | 已差分验证 | state、track/update/untrack、diff、leave 清理、payload 校验和客户端/租户速率限制。 |
| 多 Go 节点 Presence | Go 集群已验证 | 启动 state 恢复、跨节点 track/untrack、SIGKILL 后过期成员清理通过；PostgreSQL 心跳成员模型与 Phoenix Tracker CRDT/分区模型不同。 |
| 数据库 Broadcast | 已差分验证 | `realtime.send` JSON 与 `realtime.send_binary` 非空/空 bytea 经复制后以 type-4 帧投递，保留 PostgreSQL 规范 JSON 文本，encoding、二进制字节及 message-ID metadata 与原生一致。Payload 大小和共享 event 速率由选举出的 CDC leader 只检查一次；共享测试证明 1 KiB 上限及原生 5 秒已完成 bucket 行为。Go 支持原生分区名和专用 publication，并保留已有原生函数。 |
| Broadcast replay | 已差分验证 | private-only、时间/limit、顺序、`meta.replayed`/ID 和 live/replay 去重；所有竞争与鉴权失败未穷举。 |
| PostgreSQL Changes payload | 已差分验证 | 真实 publication/逻辑复制；ready 及 INSERT/UPDATE/DELETE 的 `type`、`record`、`old_record`、`columns`、`commit_timestamp`、`errors`。共享套件已对齐整数、60 位定点 numeric、bool、Unicode text、UUID、JSONB、bytea、SQL null、range、enum、domain、composite、内置多维数组、enum/domain/composite 数组、`date`、`timestamp`、`timestamptz`、`time`、`timetz` 和 `interval`，包括微秒、小写十六进制 bytea 与大 unchanged-TOAST UPDATE；pgoutput 宣告 relation 时会注册派生及无内建 codec 的 base 类型 OID/名称，ADD COLUMN 会刷新值，从 publication 移除 → DROP COLUMN → 重新加入后同一实时订阅会按新形状恢复。DEFAULT replica identity 的 DELETE 只暴露 key，FULL 返回完整旧行，自定义 `USING INDEX` 返回索引 identity。超大记录保留 column metadata 和短字段，并返回 `Error 413: Payload Too Large`；由于 Go 计算编码后的 change、原生计算 wal2json 文本，精确阈值边界可能不同。包含 TRUNCATE 后紧跟 INSERT 的事务证明两端都抑制 TRUNCATE 客户端事件并继续投递后续 INSERT。 |
| CDC RLS 与列权限 | 已差分验证/已实现 | 共享测试证明 JWT owner 行隔离；Go 校验 schema/table/publication、类型 filter、选列和 SELECT 列权限，再按 role/claims/RLS 授权每行；RLS DELETE 的 PK-only 投影已实现。 |
| CDC filter | 已差分验证 | 共享套件覆盖 `eq`、`neq`、`lt`、`lte`、`gt`、`gte`、`in`、`is`、`like`、`ilike`、`match`、`imatch`、`isdistinct`、`not`、逗号 AND、UUID 强制转换，以及非法类型值的 join-time 拒绝。 |
| CDC 选列 | 已差分验证 | 已验证在未投影列上过滤、单列投影和分组投递。 |
| 多 CDC 订阅 | 已差分验证 | join 返回两个不同数值 ID；一个匹配变更携带两个 ID 和一个投影 payload。Go 使用处于 Erlang `phash2` 数值范围内的确定性 FNV ID，但数值不等于 Erlang hash。 |
| CDC 内部实现 | 设计上部分不同 | Go 流式读取 `pgoutput`；原生 v2.111.1 对 PostgreSQL Changes 轮询临时 `wal2json` slot，对数据库 Broadcast 使用专用 `pgoutput` 连接。Go 在一个选举出的 stream 中组合两个 publication。缓冲受 `poll_max_changes`（默认 100）和约 16 MiB 编码上限约束；chunk 可在 commit 前发出，但只确认 commit LSN，断连可能重放已发 chunk。共享测试在 `poll_max_changes=25` 下完整收到 40 行事务的所有唯一行；未知 relation 会失败重试。公开行为一致，但内部、batch、telemetry 和资源不同。 |
| CDC 集群放置/故障转移 | Go 集群已验证 | `REGION_MAPPING` 校验及固定原生默认表选择最近 region，并以确定性 tenant hash 在该 region 选择存活节点，目标 region 不可用时回退本地。加密 RPC 可在目标无本地订阅时启动 owner，被动 callback 接收中继；tenant advisory lock 保护唯一持久 `{slot}_go` consumer。Docker 证明映射放置、SIGKILL 后存活节点接管、首选 region 回迁及持续投递。选择器不是原生 CPU load-aware picker；没有跨区分区或长时间故障 soak。 |
| CDC 空闲/WAL | 有边界地实现 | 空闲后第一个全局订阅先推进持久 Go slot 再报告 ready，既避免旧变更，也不会跳过 join 后写入；最后订阅退出时在相同 leader lock 下尽力推进；删除租户会停止 worker 并删除 Go slot。仍必须监控 WAL。 |
| 租户库迁移 | Schema 已验证 | 新库安装源码派生的 v2.111.1 最终 schema 和 76 个基线 `schema_migrations` 版本。全局 `use_supabase_realtime_admin` 及租户布尔 override 可选择源码派生的第 77 个可选迁移；已检查函数、trigger、index、grant、RLS、专用 Broadcast publication、role owner 和当前日分区。Janitor 创建 -1 至 +3 天并删除 72 小时以前分区。 |
| 迁移兼容保护 | Schema 已验证 | 接受精确 76 版本基线和 77 版本可选 Admin schema；未知/更新/不完整原生 schema 在修改前拒绝；旧 Go 普通表 schema 继续保持 legacy，不会声称完成 76 个迁移。Schema migration 使用 `db_user`，运行时和滚动分区维护使用 `db_user_realtime`。不支持任意历史版本升级/降级。 |
| 连接/频道/payload 限制 | 已实现/已差分验证 | 连接、频道、join、event、Presence、frame、payload 和出站队列均有限制。租户 `db_pool`、`subs_pool_size`、原生 0.95 容量预检、`db_queue_target` 授权 checkout、滚动 30 秒授权错误短路，以及 3 次错误/5 秒数据库连接限流均已实现；同一租户的并发启动会合并为一次尝试和一次错误计数。容量、队列/连接耗尽、后续拒绝及恢复通过共享故障测试。`max_bytes_per_second` 只存储未执行，原生 v2.111.1 源码也只有暴露字段而无实际执行路径。 |
| 速率准入 | 已差分验证 / Go 集群已验证 | 单节点 event、Presence、数据库 Broadcast 与 PostgreSQL Changes 使用原生风格 5 秒 bucket，数据库 Changes 有独立 limiter；共享测试证明冷启动 burst 后按已完成平均值拒绝。集群原子 reservation 与 5 秒固定 bucket 租约通过双 bus 断言，但边界语义不是原生滚动平均，未使用租约也可能保守拒绝。 |
| Heartbeat 与生命周期 | 已差分验证/已实现 | heartbeat reply、重复 join 替换、正常 leave reply/close、V1/V2 频道 token 过期定时器、topic 级有效 refresh、私有读取权限撤销、无效 refresh 的 `system`/`phx_close`、服务优雅退出、租户 disconnect/reload 和持久 slot 删除已实现；客户端场景均在两端通过。timeout race、全部 close code、backoff 和 drain 顺序未穷举。 |
| Prometheus 核心指标 | 已差分验证 / Go 集群已验证 | 鉴权 `/metrics` 和 `/metrics/{region}` 暴露原生核心 connections、tenant/global event、Presence、DB、join、byte、error、payload family。共享 E2E 检查主要 family；双节点 gate 验证全节点汇总、region 选择、未知 region 空结果和逐节点 region 状态。 |
| 原生可观测性全集 | 部分实现 | Go/process/HTTP 指标替代 BEAM/OS/Phoenix/gen_rpc。Metrics pusher 按周期分别发送 global/tenant 文本，支持 timeout、可选 Basic Auth/gzip 和重复 label；Docker receiver 已验证。租户在本地及存活集群连接都消失 10 分钟后清理其指标标签。连接/事件每 5 秒使用原生 `Billing metrics: ...` 名称输出聚合日志。W3C baggage/header/自动生成 request ID 的优先级与原生一致；原生授权/复制/replay distribution 和全部 host/id 标签未复现。 |
| OpenAPI | 已差分验证 | `/api/openapi` 返回捕获的 v2.111.1 原生文档，`/swaggerui/` 可展示；Go Swagger UI 使用 CDN，而非原生 bundle。 |
| Go 分布式 Broadcast | Go 集群已验证 | 跨节点 WebSocket 和 long-poll 投递通过；容量 65,536 的队列按最多 256 条批量通知，并在本地基准中恢复双节点吞吐；入队到 commit 之间仍有 best-effort 丢失窗口。 |
| 原生集群互通 | 未实现 | Go 节点不能加入 Erlang distribution/Phoenix PubSub/gen_rpc 集群；蓝绿迁移必须拆分流量或通过外部桥接。 |
| 区域路由/rebalancing | 已实现已测 Go 拓扑 | 心跳携带 region；region-scoped metrics、控制库 replica、加密 master-region 写入、默认/自定义 CDC region mapping、持久崩溃接管和 `REBALANCE_CHECK_INTERVAL_IN_MS` 回迁均可用。Go transport/选择算法不同于 gen_rpc 与原生 load-aware 选择；provider discovery 收敛、WAN 分区和长期 soak 未验证。 |
| 运维 UI | URL 已差分验证/UI 部分实现 | home、status、Inspector、租户/功能开关和 dashboard 相同路径通过黑盒检查。Go 提供服务端页面、Phoenix V2 浏览器 Inspector、带 CSRF 保护及敏感列遮蔽的只读 SQL Inspector、node/tenant/migration/process 诊断和原生跳转；未复现 Phoenix LiveView wire 行为及 BEAM 内部机制。 |
| 日志/tracing/计费 | 已实现，仍有 provider 边界 | 提供默认结构化日志、原生 request-ID 优先级、HTTP 完成元数据及 5 秒租户 billing 聚合。`LOGS_ENGINE=logflare` 按固定原生 backend 的 BERT/External-Term 格式向 `/logs/elixir/logger` 发送 API-key 鉴权批次，并具备批处理、有界队列和重试。OpenTelemetry 默认关闭，支持 OTLP HTTP/protobuf 或 gRPC、console、W3C 传播、常用 sampler/batch 变量、resource 属性和 HTTP route/request/tenant span；两者均通过 Docker mock receiver。真实 provider endpoint、精确 Ecto/复制/channel span 和全部 billing 字段仍未验证或不同；固定源码的 tenant/channel 日志节流 primitive 没有启用 throttle 选项的 call site，Go 未复制。 |
| Feature flags / `broadcast_adapter` | 迁移 flag 已验证，adapter 部分实现 | Go 创建或复用原生形状的全局 `feature_flags` 表，带 CSRF 防护的 UI 已验证 create/toggle/delete 持久化；全局及租户 `use_supabase_realtime_admin` 可选择原生可选迁移，租户 override 优先。Go 仍使用自身集群总线，未复现原生 Phoenix/gen_rpc 的 `broadcast_adapter` 内部机制。 |
| 原生环境变量 | 部分实现 | 核心 DB、鉴权、协议、限额、集群、janitor、Dashboard Basic Auth 和 `CF_TEAM_DOMAIN` ZTA 结果可配置；DB SSL/IP/after-connect/pool/master/replica、`RPC_TIMEOUT`、`REGION_MAPPING`、rebalancing、`MAX_HEADER_LENGTH`、listener `MAX_CONNECTIONS`、metrics RPC/pusher、`LOG_LEVEL`、Logflare 和标准 OpenTelemetry 变量已接线。BEAM/libcluster/gen_rpc socket 和许多 provider 参数仍无一一对应实现。 |

## 已执行验证

以下 gate 于 2026-09-13 通过：

```text
make verify          # go test、race detector、go vet、源码可达漏洞扫描
make docker-test     # Go Docker 共享契约
make native-test     # 同一契约运行于 supabase/realtime:v2.111.1
make native-db-test  # Go 连接原生迁移数据库
make migration-test  # 一次性 76/77 版本、role、函数和分区测试
make cluster-test    # 双 Go 节点、区域 metrics/status、无 sticky long-poll、限额、Presence、CDC leader SIGKILL
make metrics-pusher-test # Docker receiver 验证 Basic Auth、gzip、extra label 和双 scope push
make otel-test       # Docker OTLP receiver 验证 gzip、header、W3C 父链及 request/tenant 属性
make logflare-test   # Docker receiver 验证原生 BERT 批次、HTTP 元数据和 billing 聚合
```

共享 Docker 契约断言：

1. request-ID 优先级、严格 Admin/metrics Bearer 鉴权、含首次 name 形状的租户 create/update/show、精确 idle/active 六字段 health 和 tenant ping；
2. home/status/Inspector/Admin 运维路由、Dashboard Basic Auth 和跳转；Go 另验证 CSRF、功能开关持久化、只读/敏感列遮蔽 SQL、node/tenant/migration/process 诊断、replica pool size 1 下实际存在的 `supabase_mt_realtime_ro` 控制库连接、加密 master-region tenant/feature-flag 写入、映射 CDC owner、崩溃接管及首选 region 回迁；
3. 固定 OpenAPI 和原生核心 metric family；
4. HS256/384/512、RS256/384/512、ES256/384/512 和 Ed25519 的接受、JWK 精确 `kid` 选择及 fallback/error 行为、固定运行时对有效 Ed448 token 的相同拒绝，以及 V1/V2 heartbeat/join/leave 和文本/二进制帧、V1 long-poll 输出、畸形文本及支持的入站二进制布局全部截断 header/字段越界/server-only type 后连接存活、重复 join 替换、正常 leave reply/close、已选 topic/JWT/replay 精确错误，以及兄弟频道存活时的无效 refresh topic 关闭；
5. fastlane 与频道 push 的 `join_ref` 行为；
6. 公有 WebSocket Broadcast `ack`/`self`、Presence state/diff，以及 authenticated/anon 私有频道 policy、撤销 SELECT grant、租户数据库不可用时 fail closed、真实查询取消和 detach 分区的 HTTP 错误、转发 header、WebSocket/HTTP Broadcast 与 Presence、token 过期、refresh 读取撤销和原生拒绝写 reply；
7. long-poll open/join/poll/Broadcast/leave、CORS、缺失 session 处理和畸形消息后存活；
8. HTTP batch/single Broadcast 和部分负向校验，包括 JSON `null` 与逐字节一致的 octet-stream 投递；
9. JSON 及非空/空二进制数据库 Broadcast、规范 JSON 文本、message-ID metadata、无 postgres_changes 频道、原生分区、payload 上限、5 秒共享 event 准入及私有 replay metadata；
10. PostgreSQL Changes ready、INSERT/UPDATE/DELETE payload、上述 wire 类型、unchanged TOAST、schema/publication 演进、replica identity、超大记录 413、TRUNCATE 抑制、有界 40 行事务及独立 database-change 准入；
11. 全部已列类型 filter、非法 filter 拒绝和选列；
12. 多个数值订阅 ID 聚合到一次投递；
13. JWT claims RLS 行隔离。

## 已证明与未证明的边界

上述证据支持针对固定基线测试 Supabase 客户端的 Go 替代方案，以及进行纯 Go 多节点评估；它不证明：

- 所有畸形 HTTP 请求或 Phoenix 帧逐字节一致；
- 与后续原生 tag 或任意现有迁移状态兼容；
- Go/原生混合集群运行；
- WAN/网络分区、provider topology 收敛、原生 load-aware 放置、所有 PostgreSQL 类型/TOAST 边缘等价；
- 生产容量、延迟 SLO、长期无丢失或完整运维等价。

## 生产决策

当前应被视为“协议兼容的评估候选”，而不是无条件生产等价替代。代码级[安全审查](SECURITY.zh-CN.md)及依赖修复已完成，但生产切换仍需要针对目标环境的安全/IAM/网络审查、数据库克隆演练、backup/restore/rollback 流程、WAL/slot 告警、canary 或 shadow 流量、固定资源下的 load/soak 测试，以及对部署中实际使用的原生 dashboard、telemetry、billing 或区域运维能力提供替代方案。
