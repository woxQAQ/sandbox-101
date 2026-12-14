# Silo Sandbox API 与生命周期

公开 DTO 在 `types/`，Go SDK 在 `sdk/`，原生 Python SDK 在 `sdk/python/`，原生 JS/TS（Node.js & Bun）SDK 在 `sdk/js/`，HTTP 适配在 `internal/api/`，可选宿主机 E2B 协议适配层在 `internal/e2b/`（设计契约见 [RFC 0003](rfc/0003-e2b-compat-and-polyglot-sdks.md)）。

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
| `DELETE /v1/templates/:id` | 204 | 删除模板并解除其快照引用 |
| `POST /v1/templates/:id/fork` | 201 `ForkDelivery` | 从模板派生 1–32 个分支 |
| `POST /v1/claim` | 201 `SandboxDelivery` | 二选一。`image`+`shape` 按 warm → BootCache clone → cold 供给，`template_id` 按 warm → clone 供给。返回 `{sandbox, token}` |
| `GET /v1/sandboxes`、`GET /v1/sandboxes/:id` | 200 | 查询可见 sandbox 列表/详情 |
| `POST /v1/sandboxes/:id/configure` | 200 `Sandbox` | 更新 env/policy/credentials_version（执行期 `fenced=1`） |
| `POST /v1/sandboxes/:id/renew` | 200 `Sandbox` | 延长租约并递增 `config_revision` |
| `POST /v1/sandboxes/:id/pause` | 200 `Sandbox` | 捕获 sleep snapshot 并回收原 VM |
| `POST /v1/sandboxes/:id/resume` | 200 `Sandbox` | 从 sleep snapshot 启动新 VM |
| `POST /v1/sandboxes/:id/checkpoint` | 201 `Checkpoint` | 新建独立的 `ckpt-*`，暂停时复用休眠状态，无需唤醒 VM。`ttl_seconds` 默认 0，表示永不过期 |
| `POST /v1/sandboxes/:id/fork` | 201 `ForkDelivery` | 派生 1–32 个分支，返回 `{sandboxes, tokens}` |
| `DELETE /v1/sandboxes/:id` | 200 `Sandbox` | 释放 sandbox 并清理 VM |
| `GET /v1/checkpoints`、`GET /v1/checkpoints/:id` | 200 | 列出/查询租户 checkpoint |
| `DELETE /v1/checkpoints/:id` | 204 | 删除指定检查点并解除其快照引用 |
| `POST /v1/checkpoints/:id/claim` | 201 `SandboxDelivery` | 从路径指定的检查点克隆一个新 Sandbox，返回 `{sandbox, token}`，不消耗暖池。请求体可省略，等价于 `{}` |
| `POST /v1/checkpoints/:id/fork` | 201 `ForkDelivery` | 从 checkpoint 派生 1–32 个分支 |
| `GET /v1/sandboxes/:id/connect` | 101 Upgrade | `sandbox-v1` 字节中继到 Workload 2048 |
| `POST /v1/sandboxes/:id/preview` | 200 `PreviewLink` | 签发受 lease 约束的签名 Preview URL |
| `ANY /preview/*path` | 转发 | 验签、准入、可选单次 `auto_renew` 并转发 |

## 按名称使用镜像

`POST /v1/claim` 和 `POST /v1/templates` 的 `image` 接受 Docker 风格的镜像引用。请求仍需提供 `shape`。例如，`team/silo-guest:v1` 等价于 `docker.io/team/silo-guest:v1`。省略 tag 时默认使用 `latest`，单段名称 `guest` 会解析为 `docker.io/library/guest:latest`。

节点优先使用已保存的名称映射，命中时不访问 Registry，也不检查远端 tag 是否更新。未命中时同步拉取当前 Linux 架构的镜像并物化，成功后持久化映射。首次请求可能需要更长的客户端超时。需要固定版本时，可提供 `registry.example.org/team/guest@sha256:<digest>`。单独的 `sha256:<manifest-digest>` 仍只查本地。Sandbox、Template 返回的 `image` 是选中平台的 manifest digest。

同一镜像引用的并发请求共享一次拉取。每个请求按自己的期限等待，单个请求取消不影响其他等待者。全部等待者离开、节点关停或拉取达到 15 分钟上限时，服务会取消共享拉取。租户或节点的并行拉取额度已满时，新引用的请求返回 `429`。等待超时或 Registry 响应体持续传输过慢时返回 `503`。这些情况可按 `Should-Retry` 与 `Retry-After` 使用原幂等键重试。已缓存的引用直接使用本地镜像。

远程拉取支持匿名 HTTPS Registry。镜像需要满足 [Silo guest 启动契约](../guest/README.md)，包括内核、initramfs 和 sandbox-agent。普通容器镜像通常缺少这些文件。离线环境可以用 [siloctl image import](silo-control.md) 为镜像归档指定名称。

## 同一次暂停中保存多个检查点

对暂停中的 `sb-X` 调用两次 `POST /v1/sandboxes/sb-X/checkpoint`，使用不同幂等键或省略幂等键。

| 请求体 | 示例返回 ID | 保留期限 |
|---|---|---|
| `{"ttl_seconds":60}` | `ckpt-A` | 从 A 创建时算起 60 秒 |
| `{}` | `ckpt-B` | 永久，直到主动删除 |

两个检查点和暂停中的 Sandbox 共用一份状态。删除 A 后再创建会得到新 ID，B 的保留期限不变。幂等记录有效期内，同键同参重放仍返回原始结果，即使 A 已删除。用 GET 确认当前状态。已删除、已过期、其他租户、错误类型或内部 `snap-*` ID 都返回 404。Release 源 Sandbox 后仍可通过 `POST /v1/checkpoints/ckpt-B/claim` 和请求体 `{}` 从 B 创建新 Sandbox。

两个 Claim 接口都接受新 Sandbox 的 `ttl_seconds`、`on_expire`、`auto_renew`、`env`、`policy` 和 `credentials_version`。模板和检查点的 `shape` 可省略，提供时必须与来源一致。检查点 ID 只从路径读取，两个接口都拒绝请求体中的 `checkpoint_id`。幂等键绑定操作、来源和请求参数，换检查点复用同一键会返回 409。

Go SDK 分别使用 `Claim(ctx, key, types.ClaimSandboxRequest{...})` 和 `ClaimCheckpoint(ctx, id, key, types.ClaimCheckpointRequest{})`，后者请求体可省略。

`provision_source` 始终记录首次供给结果。Claim 返回 `cold`、`clone` 或 `warm`，Fork 分支返回 `fork`。Resume 和 daemon 重启都保留原值。

## 原始协议、SDK 与配额

- **Workload 协议**：`Connection: Upgrade` / `Upgrade: sandbox-v1`，长度前缀 JSON + 二进制帧，最大帧 8 MiB、chunk 64 KiB，支持 exec、持久 shell session、PTY、基础文件操作与 port forward；详见 [Protocol](../protocol/README.md) 与 [Guest](../guest/README.md)。
- **配额计算**：租户已用 slot 为活跃 `sandboxes`（非 `terminated`）与在途模板构建 VM（`purpose='build'`，非 `deleting`）数量之和；已用存储为它们的 `disk_mib` 之和加上活跃租户 `snapshots`（非 `deleting`）的 `storage_mib` 之和。同一物理快照只计费一次。最后一个引用解除且无在途读取时立即释放额度，清盘可延后重试。系统 BootCache 不计入租户配额。
- **Egress 与 Preview**：详见 [Egress](../internal/egress/README.md)。每次 Preview 请求通过 `auto_renew` 至多续租一次（可由 `Sandbox.ConfigRevision` 精确观测）。
