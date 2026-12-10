# Supabase Realtime Go 重写计划

[English](REWRITE_PLAN.md) · [中文 README](README.zh-CN.md) · [兼容性](docs/COMPATIBILITY.zh-CN.md) · [性能](docs/PERFORMANCE.zh-CN.md)

参考契约：Supabase Realtime `v2.111.1`，提交 `c0fd939282bfe5a810d2c107957b9d2947315b5d`。

## 目标

提供一个无需修改应用代码即可承接现有 Supabase Realtime 客户端和租户控制流程的 Go 服务，并通过固定原生 Docker 部署验证。公开协议、鉴权/RLS、数据库/迁移、分布式行为、运维、错误和性能分别验收。

## 阶段状态

| 阶段 | 状态 | 验收证据 |
|---|---|---|
| 1. 固定并盘点原生契约 | 完成 | 固定源码/镜像/digest；检查公开 router、Phoenix serializer、租户模型、metrics 和迁移目录。 |
| 2. 控制面与多租户 | 固定基线核心完成 | 原生形状控制记录、兼容加密、Admin CRUD/生命周期、Host 路由、缓存失效、鉴权轮换/blocklist、控制库 replica 路由/pool sizing 及加密 master-region 写入；共享 E2E、原生库复用和双 region Docker RPC 通过。 |
| 3. Phoenix 传输与 Broadcast | 已测客户端契约完成 | V1/V2 WebSocket、binary、heartbeat、join/leave、token 过期/refresh 撤销、fastlane ref、long-poll、HTTP batch/single、原生 INSERT-returning 私有 policy、查询取消/缺失分区/数据库不可用/连接限流错误、租户数据库容量、授权队列耗尽及随后滚动 30 秒错误窗口拒绝/恢复、ack/self 和负向校验通过。 |
| 4. Presence 与 replay | 已测客户端契约完成 | 单节点差分；双节点恢复、跨节点 diff、宕机清理；私有数据库 Broadcast replay 和去重。 |
| 5. PostgreSQL Changes 与 RLS | 核心完成 | 真实 pgoutput、类型化 join/filter、选列、列权限、claims RLS、多 ID、受 `poll_max_changes` 约束的事务分块、独立数据库事件准入、commit-aware 确认、原生默认/自定义 region 放置、leader 故障转移/rebalance 和空闲 slot 维护通过。共享测试和重复双节点故障测试均通过。 |
| 6. 租户 schema 与生命周期 | 固定最终 schema 完成 | 源码派生最终 schema、76 个基线版本、由 feature flag 控制的可选 Admin 迁移、管理/运行时 role 分离、分区、函数、grant、RLS、publication、janitor 和只检查保护通过。 |
| 7. Go 多节点协调 | 已测纯 Go 拓扑完成 | Broadcast batching、Presence membership、无 sticky long-poll、全局 reservation/rate lease、加密 master 写入、CDC region 放置/relay/election/rebalance 和 SIGKILL 清理通过；不能与原生互通。 |
| 8. OpenAPI、metrics 与运维 UI | 功能核心完成，原生内部部分缺失 | 固定 OpenAPI、核心 metrics、request ID、运维 URL 和 Basic Auth 通过差分；Go 全节点/region 收集、非活跃租户标签清理、metrics push、只读/遮蔽 SQL Inspector、node/tenant/migration/process 诊断、Cloudflare ZTA、OTLP trace、原生协议 Logflare 批次和 billing 聚合日志可用。LiveView 与完整 PromEx/BEAM 仍不同；provider 集成只有 mock、没有真实服务证据。 |
| 9. 性能基线 | 本地突发范围完成 | 已记录 20 客户端 Go/原生单节点和 Go 双节点各 7 次 Broadcast 原始样本、重新运行的 2 客户端 3 次样本、镜像和空闲单点样本。 |
| 10. 生产等价 | 未完成 | 代码安全审查及可达漏洞修复已完成；仍需部署安全/基础设施审查、更广负向/故障/类型覆盖、固定资源容量/soak、迁移/回滚演练和 SLO。 |

## 剩余工作

### P0：声明无条件生产等价之前必须完成

1. 明确目标部署实际需要的剩余原生运维能力。Go 已实现功能页、request ID、过期 metrics 清理、metrics push、控制库 replica/master 路由、租户 CDC 放置/rebalancing、OTLP HTTP span、原生 BERT Logflare 批次和 billing 聚合日志。精确 LiveView/BEAM/PromEx 内部机制仍由部署需求决定；Cloudflare ZTA、OTLP 与 Logflare 还需使用真实 provider、凭据和 policy 验证，如需要更深数据库/channel tracing 也需继续确认。固定原生源码含按 tenant/channel 的日志节流 primitive，但固定版本中没有 call site 传入其 throttle 选项；Go 未复制这个当前休眠的内部 primitive。
2. **代码级审查已完成：** 已审查 JWT/JWKS 算法与 claim validator、转发鉴权 header、私有频道 RLS、租户隔离、控制事件留存/加密、数据库 role 和依赖；已修复 Cloudflare 过期 token 接受问题及 toolchain/依赖可达 advisory，`make security` 通过。[安全报告](docs/SECURITY.zh-CN.md)记录了可信控制库、原生 AES-ECB、高权限 SQL Inspector，以及仍需部署侧完成的最小权限/TLS/provider 边界。
3. 在真实物理克隆库上演练 backup、原生到 Go 启动、schema/slot 观察、rollback restore 和灾难恢复。特定测试夹具兼容不等于任意升级/降级兼容。
4. 在固定 CPU/内存和真实连接/租户/payload 分布下执行阶梯饱和、慢消费者、重连风暴、Broadcast/Presence/CDC 混合负载、CDC/RLS 吞吐、重复节点/数据库故障和多小时 soak。
5. 明确 SLO 与丢失语义，特别是集群 Broadcast 入队到 commit 窗口、出站队列溢出、PostgreSQL 总线故障、持久 slot lag 和磁盘压力。

### P1：扩大协议与数据库等价范围

1. 在已经覆盖畸形文本，以及支持的入站二进制布局全部截断 header/字段越界/server-only type 后的连接存活、V1 long-poll、long-poll CORS/缺失 session/畸形消息恢复、空轮询超时、V1/V2 leave、重复 join、部分 topic/JWT/replay 精确错误和无效 refresh topic 关闭的基础上，继续差分枚举合法最大长度二进制组合、close code、heartbeat/timeout 竞争和全部 HTTP 校验 body。
2. 在现已覆盖 authenticated/anon 允许与拒绝、撤销 SELECT grant、数据库不可用时 fail closed、3 次错误/5 秒连接限流及精确 HTTP/WS 响应与恢复、租户数据库容量不足、`db_queue_target` 授权 checkout 耗尽及随后 30 秒授权错误拒绝/恢复、转发 header、数据库支持的 service-role replay、WebSocket/HTTP Broadcast 与 Presence，以及真实 HTTP 查询取消/缺失分区错误的基础上，继续扩充其余 WebSocket 故障时序/日志、数据库初始化和 RPC 错误。
3. 在现已验证高精度标量/UUID/JSONB/bytea/时间类型/内置及派生数组/range/enum/domain/composite/null、unchanged-TOAST、增量/破坏性列变更、publication 移除/重新加入、DEFAULT/FULL/自定义索引 replica identity 和超大记录 413 的基础上扩充 PostgreSQL Changes：wal2json 精确阈值边界、更多 TOAST 边缘和其他历史 PostgreSQL 版本。
4. 压测 CDC leader 反复切换及控制库/租户库中断，断言 acknowledged change 不丢失、重复重放有界且 WAL 保留有界。事务 chunk 在 commit LSN 确认前有意采用至少一次语义。
5. 为每个声明支持的历史原生 schema 添加迁移测试；未知/更新 schema 保持不修改；没有 restore 时绝不承诺回退旧镜像。

### P2：运维完善

1. 为连接限额、队列饱和、集群成员、event table 清理、CDC leader/slot lag、janitor 失败和租户数据库可用性提供替代 runbook 与告警。
2. 只添加语义真实的 metric，不伪造 BEAM/Phoenix/gen_rpc 值；记录 dashboard query 迁移方式。
3. 若项目成为正式发行版，添加 release metadata、SBOM/漏洞扫描、镜像签名、滚动升级测试和 Kubernetes 示例。

## 验收规则

只有同一个黑盒断言同时通过 Go 和固定原生镜像，才可标记“已差分验证”。源码检查或 Go 单元测试只能标记“已实现”。Go 集群测试只证明 Go-to-Go 行为。本地突发基准不代表容量或 SLO。

只有目标部署要求的每一项能力都已差分验证，或已明确从部署契约中移除，才能称为功能等价；只有 P0 在目标环境完成后，才能称为生产就绪。

## 当前发布决策

当前构建适用于针对 Supabase Realtime `v2.111.1` 的协议兼容测试和纯 Go 多节点评估。由于原生运维生态、任意迁移/回滚兼容以及生产形态可靠性/容量证据仍未完成，暂不能宣传为无条件生产等价替代。
