# 安全审查

[English](SECURITY.md) · [中文 README](../README.zh-CN.md) · [兼容性矩阵](COMPATIBILITY.zh-CN.md)

## 审查状态

这是对 2026-09-13 快照中 Go 实现的代码级审查，不是渗透测试、生产网络/IAM 审查，也不证明固定原生服务不存在漏洞。

审查范围包括租户及 Admin JWT/JWKS、Cloudflare Access、转发请求元数据、私有频道与 PostgreSQL Changes RLS、租户边界、控制库加密及集群数据、数据库角色、SQL Inspector、请求边界和源码可达依赖漏洞。

已修复两个可执行问题：

- Cloudflare Access 的签名验证此前关闭了注册 claim 校验，因此签名正确但已过期的 service token 可能不经 identity endpoint 即通过。现在启用默认 JWT claim 校验，并用过期 user/service-token 回归用例验证 fail closed。
- Go 1.24.7 toolchain 及若干依赖存在源码可达 advisory。项目现使用 Go 1.26.8，并将 pgx 升至 5.9.2、OpenTelemetry 升至 1.44、gRPC 升至 1.83.2，同时升级相应 `x/net`/`x/text`。最终 module graph 运行 `govulncheck v1.8.0` 未发现源码可达漏洞。运行阶段会应用当前 Alpine 3.22 安全更新；Trivy 0.68.2 使用 2026-09-13 漏洞库扫描镜像 `sha256:7a8dd2a078e44c720ed6e651b8285c3d4201041b60fe214965186eacdc06a932`，OS 包及 Go 二进制发现数均为零。

## 已验证控制

| 边界 | 当前控制 | 证据 |
|---|---|---|
| 租户 JWT 算法 | 明确允许 HS256/384/512、RS256/384/512、ES256/384/512，以及固定原生命名的 Ed25519/Ed448；key type 必须与算法匹配。`none`、PS256 和错误 key family 均失败。 | 单测和共享 Docker JWT/JWK 矩阵；固定运行时拒绝 Ed448，Go 对齐该结果。 |
| 租户 JWT claim | 必须包含 `role` 与 `exp`；HTTP、WebSocket、long-poll、Admin 和 metrics 均校验过期时间及 `JWT_CLAIM_VALIDATORS`。 | 单测及共享过期/refresh/撤权测试。 |
| Admin/metrics token | 使用原生严格的 `Authorization: Bearer ` 解析；支持当前/下一个 Admin secret、独立 metrics secret 和 token blocklist。 | Go/原生共享负向及轮换测试。 |
| Host 租户隔离 | Host 第一段选择唯一控制租户；Hub 订阅、配额、连接 reservation、CDC callback 和集群事件都携带 tenant ID。 | 共享双租户行为及 Go 集群测试；代理/通配域组合未穷举。 |
| 私有 Broadcast/Presence | JWT claim 和转发 header 写入事务级 PostgreSQL setting，由真实 RLS SELECT/INSERT policy 决定访问；identifier 已清理，值使用绑定参数。 | 共享允许/拒绝/header/service-role 测试。 |
| PostgreSQL Changes | 校验 schema/table/publication、类型化 filter、选列权限、role 和行 RLS；每个投递行都用事务级 role/claims/headers 重新鉴权。 | 共享 payload/filter/projection/RLS/replica-identity 套件。 |
| 跨 region 控制写入 | 控制 RPC 中的租户凭据/JWT 材料使用随机 nonce AES-GCM，并认证 kind/request/target 元数据；master 节点或密钥缺失时 fail closed。 | 单元篡改/AAD 测试与 Docker master-region 故障测试。 |
| HTTP 资源边界 | Header、listener 连接、WebSocket frame、租户 payload、long-poll 输入、出站队列和请求 body 都有边界；heartbeat 与 shutdown 有 deadline。 | 单元/共享限制测试及配置校验。 |
| Dashboard 修改 | Admin 页面受 Basic Auth 或 Cloudflare Access 保护；feature flag 与 SQL POST 需要 HMAC CSRF token；HTML 使用 `html/template` 和安全 header。 | 路由、鉴权和 CSRF 测试。 |

## 信任边界与剩余安全工作

以下项目使当前版本仍不能声明无条件生产安全等价：

1. **PostgreSQL 集群总线属于敏感基础设施。** 控制 RPC 凭据已加密，但普通 Broadcast、Presence、CDC 和无 sticky long-poll 事件内容未由 Go 应用端到端加密。大事件或非 NOTIFY 事件可在 `go_cluster_events` 保留最长一小时，Presence 状态另存至清理时；long-poll frame 自身可能含 access token。应使用专用私有控制库、带证书校验的 TLS、严格角色/网络策略、加密存储与备份及访问审计。如果数据库运维人员不在可信边界内，应用层加密或缩短留存仍是待办。
2. **原生兼容租户 secret 存储使用 AES-128-ECB。** 这是读取固定原生表示的兼容要求，但不提供认证加密。必须保护并轮换 `DB_ENC_KEY`、限制表和备份访问并演练轮换；集群控制 RPC 另行派生密钥并使用 AES-GCM。
3. **SQL Inspector 是高权限运维工具。** PostgreSQL read-only transaction、30 秒超时、1,000 行上限和按列名遮蔽可降低误操作，但不能让任意 `SELECT` 对所有昂贵/有副作用函数安全，也不能杜绝通过表达式或 alias 绕过敏感值遮蔽。Dashboard 必须置于 TLS 上的强 ZTA/Basic Auth 后，并让 replica 连接使用真正只读、最小权限角色；不得对租户用户开放。
4. **转发 header 有意对 RLS 可见。** 这符合 policy 用法，但 `request.headers` 会包含 Authorization/cookie 等凭据。Policy 与租户库属于可信边界；不得记录或持久化这些 setting，并应审查自定义 policy 是否意外暴露信息。
5. **`service_role` 有意绕过 RLS。** 能为某租户签发该 role 有效 token 的主体拥有该租户完整私有 Broadcast/Presence 权限，因此租户 JWT secret/JWK signing key 必须按高价值密钥管理和轮换。
6. **通配 CORS 与关闭 WebSocket origin 检查和固定原生服务一致。** 鉴权不得依赖浏览器 origin；token 不应进入不可信页面，并应在可信 ingress 终止 TLS。
7. **Provider 与部署证据仍在外部。** Cloudflare、OTLP、Logflare 契约使用本地 mock provider；生产 issuer/audience policy、证书轮换、egress TLS、secret 下发、IAM、网络策略和审计留存仍需环境级审查。
8. **Docker 中控制/租户角色仅用于开发。** 生产应拆分并验证 migration、runtime、control reader/writer 与 cluster-bus 权限，不能复用本地 superuser 配置。

## 复现源码漏洞 gate

```bash
make security
make image-security
```

源码目标固定使用 `golang.org/x/vuln/cmd/govulncheck` v1.8.0，同时查询当前 Go 漏洞数据库；镜像目标重建运行镜像，并要求 Trivy 在任意 severity 发现时失败。通过表示分析到的源码调用图和该精确本地镜像中识别出的包没有已知发现；它不覆盖部署配置、其他 build variant 的休眠路径或未知漏洞。结果具有时效性，每次发布必须刷新。

## 发布要求

生产切换前，应针对精确 release digest 重新运行源码和容器镜像扫描、生成 SBOM、逐项审查而非机械接受 severity 数量、使用非 superuser 数据库角色、以真实 provider 验证 TLS/Cloudflare policy、测试备份与密钥轮换，并执行租户隔离和鉴权渗透测试。每个例外都应绑定负责人和到期时间。
