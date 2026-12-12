# Silo Sandbox API 与生命周期

公开 DTO 在 `types/`，Go SDK 在 `sdk/`，HTTP 适配在 `internal/api/`。

## 鉴权、可选幂等与错误

- 使用 `Authorization: Bearer TOKEN`。`root` 管理租户与节点状态，并可通过 `X-Tenant-ID` 指定 owner；`tenant` 管理自身 sandbox/checkpoint/build；`sandbox` token 仅能访问自身并调用 `renew`/`release`。未知与外来对象统一返回 404。
- **可选 `Idempotency-Key`**：客户端可在写请求附带 1–256 字节 `Idempotency-Key`。若传入，同键同参（含解析后的隐式默认配置）在保留期内返回缓存结果；并发在途返回 `409 conflict` + `Should-Retry: true`；同键异参返回 `409 conflict` + `Should-Retry: false`。**仅确定零副作用的前置失败**才会释放幂等键允许同键重试；凡 `Uncertain`、越过副作用边界后的失败、panic、超预期完成时间（15 分钟）或进程崩溃遗留的 `in_flight` 键均转为 `outcome_unknown` 保留占位，同键重放返回 `503 result_unknown` + `Should-Retry: false`（不传则直接同步执行）。
- **结构化重试头 `Should-Retry`**：错误响应按三态语义写入 `Should-Retry` 头：`true` 表示确定可安全重试（通常附带 `Retry-After`），`false` 表示禁止或无意义重试，未分类的 `500 internal` 与 panic 恢复路径不输出重试头（并清除已写入的重试头）。
- **凭据版本（`POST /v1/credentials`）**：冻结一组不可变 `{value, hosts, header, placeholder}` 至节点私有存储并返回 `version`，不进入 SQLite 和离线备份；`claim`/`configure` 通过 `credentials_version` 引用。`env` 键名与凭据名冲突返回 400。

| Code | HTTP | `Should-Retry` | 说明 |
|---|---:|---|---|
| `not_found` | 404 | `false` | 对象不存在或无权可见 |
| `forbidden` | 403 | `false` | 需要 root 权限 |
| `invalid` | 400 | `false` | 请求参数或 JSON 非法 |
| `conflict` | 409 | `true`（仅 `in_flight`）/ `false` | 并发在途幂等键可重试；其余生命周期/fence/同键异参冲突不可重试 |
| `resource_exhausted` | 429 | `true` | 租户配额或宿主容量不足（附 `Retry-After`） |
| `incompatible` | 422 | `false` | 不支持的配置或宿主不兼容 |
| `temporarily_unavailable` | 503 | `true` | 明确零副作用的瞬态故障（附 `Retry-After`） |
| `result_unknown` | 503 | `false` | 宿主探测或幂等结果不确定，保留现场禁止盲目重试 |
| `internal` | 500 | *（省略）* | 未分类内部错误（不泄漏私有路径或 secret） |

## 同步 REST 路由

所有变更端点均为直接同步返回（无 `/v1/operations/:id` 或 `Prefer: respond-async`）：

| 路由 | 响应 | 行为 |
|---|---|---|
| `GET/HEAD /healthz` | 200 | 进程健康检查 |
| `GET /v1/status` | 200 `NodeStatus` | root 查询 drain 状态 |
| `POST /v1/node/drain` | 200 `DrainResult` | root 停止新分配 |
| `POST /v1/tenants` | 201 `Tenant` | root 创建/更新租户配额与 token |
| `POST /v1/credentials` | 201 `CredentialsVersion` | tenant 冻结 host-only 凭据版本 |
| `POST /v1/templates` | 201 `Template` | 从 `image` + `shape` (+ `warmup` / 可选 `ttl_seconds`) 构建租户模板（`tpl-*`） |
| `GET /v1/templates`、`GET /v1/templates/:id` | 200 | 列出/查询租户模板 |
| `DELETE /v1/templates/:id` | 204 | 取消发布模板并交给 GC 回收 |
| `POST /v1/templates/:id/fork` | 201 `ForkDelivery` | 从模板派生 1–32 个分支 |
| `POST /v1/sandboxes` | 201 `SandboxDelivery` | 领取 sandbox：`image`+`shape` 走 warm → golden clone → cold 三级降级；`template_id` 或 `checkpoint_id` 走单一来源；返回 `{sandbox, token}` |
| `GET /v1/sandboxes`、`GET /v1/sandboxes/:id` | 200 | 查询可见 sandbox 列表/详情 |
| `POST /v1/sandboxes/:id/configure` | 200 `Sandbox` | 更新 env/policy/credentials_version（执行期 `fenced=1`） |
| `POST /v1/sandboxes/:id/renew` | 200 `Sandbox` | 延长租约并递增 `config_revision` |
| `POST /v1/sandboxes/:id/pause` | 200 `Sandbox` | 捕获 sleep snapshot 并回收原 VM |
| `POST /v1/sandboxes/:id/resume` | 200 `Sandbox` | 从 sleep snapshot 启动新 VM |
| `POST /v1/sandboxes/:id/checkpoint` | 201 `Checkpoint` | 发布 checkpoint（`ckpt-*`；paused 源不唤醒；可选 `ttl_seconds`，0 表示永不过期） |
| `POST /v1/sandboxes/:id/fork` | 201 `ForkDelivery` | 派生 1–32 个分支，返回 `{sandboxes, tokens}` |
| `DELETE /v1/sandboxes/:id` | 200 `Sandbox` | 释放 sandbox 并清理 VM |
| `GET /v1/checkpoints`、`GET /v1/checkpoints/:id` | 200 | 列出/查询租户 checkpoint |
| `DELETE /v1/checkpoints/:id` | 204 | 取消发布 checkpoint 并交给 GC 回收 |
| `POST /v1/checkpoints/:id/fork` | 201 `ForkDelivery` | 从 checkpoint 派生 1–32 个分支 |
| `GET /v1/sandboxes/:id/connect` | 101 Upgrade | `sandbox-v1` 字节中继到 Workload 2048 |
| `POST /v1/sandboxes/:id/preview` | 200 `PreviewLink` | 签发受 lease 约束的签名 Preview URL |
| `ANY /preview/*path` | 转发 | 验签、准入、可选单次 `auto_renew` 并转发 |

## 原始协议、SDK 与配额

- **Workload 协议**：`Connection: Upgrade` / `Upgrade: sandbox-v1`，长度前缀 JSON + 二进制帧，最大帧 8 MiB、chunk 64 KiB，支持 exec、持久 shell session、PTY、基础文件操作与 port forward；详见 [Protocol](../protocol/README.md) 与 [Guest](../guest/README.md)。
- **配额计算**：租户已用 slot 为活跃 `sandboxes`（非 `terminated`）与在途模板构建 VM（`purpose='build'`，非 `deleting`）数量之和；已用存储为它们的 `disk_mib` 之和加上活跃 `snapshots`（非 `deleting`，含 `tpl-*`/`ckpt-*`）的 `storage_mib` 之和；系统 `gold-*` 不计入租户配额。
- **Egress 与 Preview**：详见 [Egress](../internal/egress/README.md)。每次 Preview 请求通过 `auto_renew` 至多续租一次（可由 `Sandbox.ConfigRevision` 精确观测）。
