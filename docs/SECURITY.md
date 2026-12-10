# Security review

[中文](SECURITY.zh-CN.md) · [README](../README.md) · [Compatibility](COMPATIBILITY.md)

## Review status

This is a code-level review of the Go implementation at the 2026-09-13 snapshot. It is not a penetration test, a review of a production network/IAM deployment, or proof that the pinned native service has no vulnerabilities.

The review covered tenant and Admin JWT/JWKS handling, Cloudflare Access, forwarded request metadata, private-channel and PostgreSQL Changes RLS, tenant boundaries, control-database encryption and cluster data, database roles, the SQL Inspector, request bounds, and source-reachable dependency vulnerabilities.

Two actionable findings were fixed:

- Cloudflare Access signature verification had disabled registered-claim validation. A correctly signed expired service token could therefore pass without calling the identity endpoint. Default JWT claim validation is now enabled, and expired user/service-token regression cases fail closed.
- The Go 1.24.7 toolchain and several dependencies had source-reachable advisories. The project now builds with Go 1.26.8 and upgrades pgx to 5.9.2, OpenTelemetry to 1.44, gRPC to 1.83.2, and the corresponding `x/net`/`x/text` versions. `govulncheck v1.8.0` reports no source-reachable vulnerabilities for the final module graph. The runtime stage applies current Alpine 3.22 security updates; Trivy 0.68.2 with its 2026-09-13 database reports zero OS-package and zero Go-binary findings for image `sha256:7a8dd2a078e44c720ed6e651b8285c3d4201041b60fe214965186eacdc06a932`.

## Verified controls

| Boundary | Current control | Evidence |
|---|---|---|
| Tenant JWT algorithms | Explicit HS256/384/512, RS256/384/512, ES256/384/512 and pinned-native Ed25519/Ed448 names; key types must match algorithms. `none`, PS256 and mismatched key families fail. | Unit and shared Docker JWT/JWK matrices. The pinned runtime rejects Ed448 at runtime and Go matches that outcome. |
| Tenant JWT claims | `role` and `exp` are required; expiration and configured `JWT_CLAIM_VALIDATORS` are checked on HTTP, WebSocket, long-poll, Admin and metrics paths. | Unit tests plus shared expiry/refresh/revocation tests. |
| Admin and metrics tokens | Exact native `Authorization: Bearer ` parsing, current/next Admin secrets, separate metrics secret and token blocklists. | Shared Go/native negative and rotation tests. |
| Host tenant isolation | The first Host label selects one control tenant. Hub subscriptions, quotas, connection reservations, CDC callbacks and cluster events carry that tenant ID. | Shared two-tenant behavior and Go cluster tests. Proxy/wildcard deployment combinations are not exhaustive. |
| Private Broadcast/Presence | JWT claims and forwarded request headers are installed as transaction-local PostgreSQL settings; actual RLS SELECT/INSERT policies decide access. Identifiers are sanitized and values are bound parameters. | Shared allow/deny/header/service-role tests. |
| PostgreSQL Changes | Schema/table/publication, typed filters, selected-column privileges, role and row RLS are validated. Each delivered row is re-authorized with transaction-local role/claims/headers. | Shared payload/filter/projection/RLS/replica-identity suite. |
| Control writes between regions | Tenant credentials and JWT material in control RPC requests/responses use AES-GCM with random nonces and authenticated kind/request/target metadata. Missing master nodes or encryption material fail closed. | Unit tamper/AAD tests and Docker master-region failover tests. |
| HTTP resource bounds | Header, listener connection, WebSocket frame, tenant payload, long-poll input, outbound queue and request-body bounds are configured; heartbeat and shutdown deadlines exist. | Unit/shared limit tests and configuration validation. |
| Dashboard mutations | Basic Auth or Cloudflare Access protects Admin pages. Feature-flag and SQL POST actions require an HMAC CSRF token; HTML uses `html/template` and security headers. | Route, auth and CSRF tests. |

## Trust boundaries and remaining security work

These items prevent an unconditional production-security claim:

1. **The PostgreSQL cluster bus is sensitive infrastructure.** Control RPC credentials are encrypted, but ordinary Broadcast, Presence, CDC and non-sticky long-poll event contents are not end-to-end encrypted by the Go application. Large/non-notify events can remain in `go_cluster_events` for up to one hour; Presence state has its own table until cleanup. A long-poll frame may itself contain an access token. Use a dedicated private control database, TLS with certificate verification, tightly scoped roles/network policies, encrypted storage/backups and access auditing. Application-level encryption or shorter retention is still open work if database operators are outside the trusted boundary.
2. **Native-compatible tenant-secret storage uses AES-128-ECB.** This is required to read the pinned native representation but does not provide authenticated encryption. Protect and rotate `DB_ENC_KEY`, restrict table and backup access, and rehearse rotation. The cluster control-RPC key is separately derived and used with AES-GCM.
3. **The SQL Inspector is a privileged operator tool.** PostgreSQL read-only transactions, a 30-second timeout, a 1,000-row cap and name-based masking reduce accidents; they do not make arbitrary `SELECT` safe against every expensive/side-effecting function or expression/alias-based secret disclosure. Put the Dashboard behind strong ZTA/Basic Auth over TLS and give its replica connection a genuinely read-only, least-privilege database role. Do not expose it to tenant users.
4. **Forwarded headers are deliberately visible to RLS.** This matches policy use cases but includes credentials such as Authorization/cookies in `request.headers`. Policies and tenant databases are inside the trusted boundary; do not log or persist these settings and review custom policies for accidental disclosure.
5. **`service_role` is an intentional RLS bypass.** Anyone able to mint a valid tenant token with that role has full private Broadcast/Presence access for that tenant. Tenant JWT secrets and JWK signing keys therefore require high-value secret handling and rotation.
6. **Wildcard CORS and disabled WebSocket origin checks match the pinned native service.** Authorization must never rely on browser origin. Keep tokens out of untrusted pages and terminate TLS at a trusted ingress.
7. **Provider and deployment proof remains external.** The Cloudflare, OTLP and Logflare contracts use local mock providers. Production issuer/audience policy, certificate rotation, egress TLS, secret delivery, IAM, network policies and audit retention still need an environment-specific review.
8. **The control/tenant Docker roles are development roles.** Production migration, runtime, control-reader/writer and cluster-bus privileges should be separated and tested. Never reuse the local superuser settings.

## Reproduce the source vulnerability gate

```bash
make security
make image-security
```

The source target pins `golang.org/x/vuln/cmd/govulncheck` v1.8.0 while querying the current Go vulnerability database. The image target rebuilds the runtime and asks Trivy to fail on findings of any severity. Clean results cover known source-reachable symbols and packages detected in that exact local image; they do not cover deployment configuration, dormant code paths in other build variants, or unknown vulnerabilities. Results are time-specific and must be refreshed for every release.

## Release requirements

Before production cutover, rerun source and container-image scans using the exact release digest, produce an SBOM, review the findings rather than accepting severity counts blindly, use non-superuser database roles, verify TLS and Cloudflare policies against the real providers, test backup/key rotation, and perform tenant-isolation and authorization penetration tests. Findings and exceptions should be tied to an owner and expiry date.
