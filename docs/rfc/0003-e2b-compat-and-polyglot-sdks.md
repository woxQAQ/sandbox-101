# RFC 0003 — E2B SDK 兼容层与原生 Python / JS (Node & Bun) SDK

- **状态**：已实现（基线 `6114eb10` 之上）
- **基线提交**：`6114eb10`
- **范围**：
  - 宿主机可选 E2B 协议适配层：`internal/e2b/`、`cmd/silo/config.go`、`internal/application/`、`internal/dataplane/`、`internal/sandbox/`
  - 最小核心与 Guest 边界修正：`types.Sandbox.Metadata`（向后兼容）、`guest/agent` 移除 `exec`/`pty_open` 的 60 秒无输入强杀（仅保留给 `fs_write`，零线缆格式变更）
  - 原生多语言 SDK：`sdk/python/`、`sdk/js/`（TypeScript，同时支持 Node.js 与 Bun）与 `protocol/testdata/` 跨语言黄金测试向量
- **关联决策**：沿用 [RFC 0002](0002-clarify-domain-model.md) 的领域模型（`Image` / `Template` / `Checkpoint` / `Sandbox`）、[Sandbox API](../sandbox-api.md) 的 `/v1` 契约与 [Protocol](../../protocol/README.md) 的 `sandbox-v1` 帧协议；**不在 Guest 内引入 `envd` 或第二套 agent**。

---

## 1. 背景与目标

Silo 已具备完整的单宿主 microVM 控制面、三级供给阶梯、检查点/分支、宿主机凭据注入与静态 musl Rust `sandbox-agent`，但对外消费面目前只有 Go `sdk/` 与原始 HTTP + `Upgrade: sandbox-v1` 协议。这带来了两类实际接入阻力：

1. **多语言原生接入成本高**：AI Agent 编排与 Web 后端生态以 Python 和 JavaScript/TypeScript（Node.js / Bun）为主力。Silo 数据面采用自定义 `HTTP/1.1 101 Upgrade: sandbox-v1` 与 8 字节大端头长度前缀 JSON+Binary 帧协议（非 WebSocket、非标准 gRPC），接入方难以零成本手写可靠客户端，也容易遗漏预读缓冲拼接、流级背压隔离、TCP 半关闭、`Should-Retry` 三态错误与 `Idempotency-Key` 纪律。
2. **存量 E2B 生态无法零代码复用**：大量现成 Agent 框架与工具链已原生集成官方 **E2B SDK**（Python `e2b` / JS `e2b`），并支持通过 `E2B_API_URL`、`E2B_SANDBOX_URL`、`E2B_API_KEY` 指向自托管后端。若 Silo 提供协议兼容层，现有 E2B 用户无需重写业务代码即可切换到 Silo。

本 RFC 将上述需求明确拆分为**两条正交轨道**，避免把 E2B 的协议取舍反向泄漏进 Silo 核心：

| 轨道 | 目标用户 | 协议栈 | 定位 |
|---|---|---|---|
| **原生 Python / JS SDK** | 直接集成 Silo 完整能力的业务与框架（Python、Node.js、Bun） | Silo `/v1/*` REST + `Upgrade: sandbox-v1` | 一等公民，完整暴露 Template / Checkpoint / Fork / Credentials / Session / PortForward / Preview / Idempotency |
| **E2B SDK 兼容层** | 已使用官方 `e2b` Python/JS SDK 的存量应用与生态工具 | E2B Control REST + `envd` ConnectRPC/REST + 用户端口转发 | 宿主机侧可选适配层，将 E2B 请求无损/有界翻译为 Silo 领域服务与 `sandbox-agent:2048` RPC |

### 非目标（Non-Goals）

- **不在 Guest 镜像中运行 E2B `envd`**：避免双 daemon 状态分裂（参见 [CubeSandbox 研究](../research/cubesandbox.md) 对 `cube-agent` 与 `envd` 分工冲突的分析）、避免引入 Go 运行时开销，并保持“无 NIC + 单静态 musl 二进制”契约不变。
- **不改造 Silo `/v1` 核心契约去迎合 E2B**：不引入 E2B 模板构建 CLI/远程 Docker build API；`Checkpoint`、`Fork`、`Credentials`、`BootCache` 等 Silo 一等概念不受 E2B 兼容层牵制。
- **不支持浏览器直连 `Upgrade: sandbox-v1`**：浏览器与纯边缘 Worker 环境无法发起自定义非 WebSocket HTTP Upgrade 或执行 TCP 半关闭；原生 JS SDK 定位于服务端 JavaScript 运行时（**Node.js `>= 20` 与 Bun `>= 1.2`**）。
- **暂不支持 E2B 文件监控（`WatchDir` / `CreateWatcher`）**：与项目根目录 README 中「File watch outside current scope」一致，返回标准 ConnectRPC `unimplemented`。
- **不内建 `@e2b/code-interpreter` 专属内核协议**：Code Interpreter 是运行在沙箱内独立端口（通常 `49999`）的应用服务；只要镜像运行兼容服务，经由本提案的用户端口转发（`get_host(port)`）即可自然透传。

---

## 2. 总体架构与核心取舍

```mermaid
flowchart LR
    subgraph Native["Silo 原生多语言 SDK"]
        GoSDK["Go sdk/"]
        PySDK["Python sdk/python"]
        JSSDK["JS/TS sdk/js (Node & Bun)"]
    end

    subgraph E2BClients["未修改的官方 E2B SDK"]
        E2BPy["e2b (Python)"]
        E2BJS["e2b (Node & Bun)"]
    end

    subgraph SiloDaemon["silo 进程"]
        BizHTTP["Business HTTP (:listen)\n/v1/* + Upgrade: sandbox-v1 + /preview/*"]
        E2BAdapter["可选 E2B Adapter (--e2b-listen)\nControl REST + envd ConnectRPC/REST + Port Proxy"]
        Core["Authenticator / Catalog / Sandbox / Dataplane"]
        BizHTTP --> Core
        E2BAdapter --> Core
    end

    GoSDK --> BizHTTP
    PySDK --> BizHTTP
    JSSDK --> BizHTTP
    E2BPy --> E2BAdapter
    E2BJS --> E2BAdapter
    Core -->|AF_VSOCK 2048| Agent["Guest sandbox-agent"]
```

### 2.1 为什么 E2B 兼容层选择「进程内可选 Adapter（`--e2b-listen`）」

对比三种落地形态：

| 方案 | 优点 | 致命短板 / 成本 | 结论 |
|---|---|---|---|
| **A. Guest 内跑 E2B `envd`** | 协议天然 100% 一致 | 引入第二个 guest daemon；状态与 `sandbox-agent` 分裂；镜像体积与内存上升；需要额外端口转发与独立鉴权；破坏 Silo 最小静态 guest 契约 | **拒绝** |
| **B. 独立 Sidecar 代理 (`cmd/silo-e2b`)** | 依赖与发布解耦；强制 dogfood `/v1` API | 1. **`envdAccessToken` 权能难题**：Silo 数据库只保存 `sandboxes.token_digest`，`POST /sandboxes/{id}/connect` 重连时无法重新取回明文 sandbox token；外置代理若将 tenant token 封装进 `envdAccessToken` 会破坏单沙箱最小权限边界，若不封装则需 Silo 新增额外 token 签发端点。<br>2. 多一跳本地 TCP/HTTP 转发与进程编排。 | 备选（见 §6） |
| **C. 进程内可选 Adapter (`internal/e2b` + `--e2b-listen`)** | 1. **直接复用节点私有密钥轮换（`PreviewKeySet`）**，用独立域分离标签 `e2b-envd-v1` 签发无状态、绑定 `(sandbox_id, tenant_id, creation_epoch)` 的单沙箱 `envdAccessToken`，验证后直接构造 `auth.Principal{TenantID, SandboxID}` 走 `Dataplane.AdmitData` / `Dataplane.Connect`。<br>2. 独立监听器支持 HTTP/2（TLS ALPN + `h2c`），不影响主业务口 `/v1/sandboxes/:id/connect` 的 HTTP/1.1 Hijack。<br>3. 未配置 `--e2b-listen` 时默认关闭、零暴露面。<br>4. 按端口-适配器模式仅依赖窄服务接口，未来需要拆出独立进程时成本极低。 | 根 `go.mod` 引入 ConnectRPC/proto 编解码（`google.golang.org/protobuf` 已在间接依赖中） | **推荐** |

### 2.2 原生 SDK 的目录布局与协议测试向量

保持现有 Go 模块路径 `github.com/woxQAQ/silo/sdk` 不变，新增两个独立语言包目录，并通过共享测试向量锁定跨语言帧协议一致性：

```text
protocol/
  frame.go
  testdata/
    wire_v1_golden.json   # Go / Rust / Python / JS(Node & Bun) 共享的帧编解码黄金向量
sdk/
  client.go               # 现有 Go SDK（路径不变，零破坏）
  python/                 # Python 包（pyproject.toml, src/silo/, tests/）
  js/                     # TypeScript 包（package.json, tsconfig.json, src/, test/；兼容 Node >= 20 与 Bun >= 1.2）
```

**跨语言 JSON 帧编码与解码验证口径**：
- Go [`protocol/frame.go`](../../protocol/frame.go) 使用 `json.Marshal`（默认按字典序排 map key，并将 `<`、`>`、`&` 转义为 `\u003c` 等）；Python `json.dumps` 默认带空格且 `ensure_ascii=True`；Node/Bun `JSON.stringify` 保留插入序且不转义 `<>&`。
- 因此 `wire_v1_golden.json` 分为两类断言：
  1. **编码字节级一致**：覆盖规范化帧头（固定结构体字段序、无多余空白——Python 强制 `separators=(",", ":"), ensure_ascii=False`、单键或不含 `<>&` 的 ASCII 安全 `params`、64 KiB / 8 MiB 边界与 raw binary payload）；
  2. **跨语言解码等价**：覆盖多键 `params`、HTML 特殊字符（`<>&`）、非 ASCII UTF-8、非法长度与截断帧，验证四端（含 Node 与 Bun）解码出的结构化 `Frame` 与错误分类完全一致。

---

## 3. 原生 Python & JS (Node.js / Bun) SDK 设计

### 3.1 统一概念模型与能力覆盖

Python 与 JS/TS SDK 共享一致的分层抽象，不做过度封装，也不隐藏 Silo 的显式语义：

1. **`SiloClient`（控制面 + 连接工厂）**：持有 `endpoint`、`token`、可选 `tenant`（供 `root` 指定 `X-Tenant-ID`）、TLS 配置与超时策略，提供全部 `/v1/*` 同步方法与 `connect(sandbox_id)`。
2. **`SandboxConnection`（Workload 2048 通道）**：封装一条 `Upgrade: sandbox-v1` 长连接，支持按 `id` 路由的并发短 RPC 与流式读写。
3. **`SandboxHandle` / `Sandbox`（高阶语法糖，可选）**：由 `client.claim(...)` 返回的交付结果派生（绑定 `sandbox.id` 与可选 sandbox `token`），提供 `exec` / `files` / `sessions` / `pty` / `port_forward` / `preview` / `checkpoint` / `fork` / `pause` / `resume` / `renew` / `release`，并支持上下文自动关闭连接（默认**不**在退出上下文时隐式 `release` 沙箱，除非显式传入 `auto_release=True`，避免意外销毁长生命周期或需保留检查点的沙箱）。

完整能力矩阵：

| 分组 | 方法 | 底层契约 |
|---|---|---|
| 沙箱生命周期 | `claim`, `claim_checkpoint`, `get`, `list`, `configure`, `renew`, `pause`, `resume`, `release`, `fork` | `POST /v1/claim`, `/v1/sandboxes/*`, `/v1/checkpoints/:id/claim` |
| 模板与检查点 | `create_template`, `templates`, `get_template`, `delete_template`, `fork_template`, `checkpoint`, `checkpoints`, `get_checkpoint`, `delete_checkpoint`, `fork_checkpoint` | `/v1/templates*`, `/v1/checkpoints*` |
| 凭据与预览 | `create_credentials`, `preview` | `POST /v1/credentials`, `POST /v1/sandboxes/:id/preview` |
| 节点与租户（root） | `status`, `drain`, `put_tenant` | `/v1/status`, `/v1/node/drain`, `/v1/tenants` |
| Workload 进程与终端 | `info`, `exec`（含 `argv`/`cwd`/`env`/`detach`/流式 `stdin`）, `proc_ps`, `proc_kill`, `cancel`, `proc_logs`, `proc_attach`, `pty_open`, `pty_resize` | `sandbox-v1` Workload 2048 |
| 持久化 Shell 会话 | `session_create`, `session_list`, `session_rm`, `exec(session_id=...)` | `sandbox-v1` Workload 2048 |
| 文件系统 | `fs_read`（`offset`/`length` 流式）, `fs_write`（64 KiB 分块流式）, `fs_stat`, `fs_list`, `fs_mkdir`, `fs_rm`, `fs_rename` | `sandbox-v1` Workload 2048 |
| 端口转发 | `port_forward(port)` | 独立 `Upgrade: sandbox-v1` + `port_forward` → Raw Duplex Stream |

### 3.2 `Upgrade: sandbox-v1` 传输层与背压隔离契约

这是 Python 与 JS SDK 最容易踩坑的边界，必须在设计上强制约束：

1. **原始 HTTP/1.1 Upgrade，而非 WebSocket**：
   - 服务端 [`internal/api/data.go`](../../internal/api/data.go) 强制校验 `r.ProtoMajor == 1`、`Connection: Upgrade` 与 `Upgrade: sandbox-v1`，返回 `HTTP/1.1 101 Switching Protocols` 后即切换为原始双工字节流。
   - 握手读取器**必须**保留响应头 `\r\n\r\n` 之后已经被底层缓冲预读的字节（等价于 Go [`sdk/client.go`](../../sdk/client.go) 的 `bufferedConn`），否则首帧将被截断。
   - 若服务端返回非 `101`（如 `404` / `409` / `429` / `503`），必须按标准控制面 `APIError` 解析响应体与 `Should-Retry` / `Retry-After` 头，而不是抛出模糊的升级失败异常。
2. **背压隔离与防「30 秒连坐断连」（关键约束）**：
   - 对照 [`guest/agent/src/server.rs`](../../guest/agent/src/server.rs)（`mpsc::channel(8)` + `Output::send` 30 秒超时）：`sandbox-agent` **没有逐流滑动窗口**，整条连接共享一个容量为 8 的发送队列；只要客户端停止从 socket 读数据超过 30 秒，guest 会 `cancel` **整条连接**并杀死该连接上所有前景进程组。
   - 因此原生 Python / JS SDK 必须遵守两条硬纪律：
     1. **读循环永不因单个 RPC 慢消费而阻塞底层 socket**：若单个复用 RPC 的本地有界队列满，读循环不得暂停从 socket 读帧（否则同连接上用于救急的 `cancel` / `proc_kill` / `pty_resize` 与其他 RPC 会发生队头阻塞，30 秒后整条连接连坐崩溃）；必须对该单次慢 RPC 触发显式 `StreamOverflowError` 并继续丢弃该 ID 后续输出帧，保持同连接其余控制调用可通行。
     2. **高吞吐或慢消费流推荐使用独占连接**：`SandboxHandle` 对长生命周期流式操作（大输出 `exec`、交互式 `pty_open`、大文件 `fs_read`）默认提供/推荐独立 `connect()` 连接（依赖 TCP 窗口天然施加单流端到端背压），与用于短平快控制面 RPC 的共享复用连接分离。
3. **交互式流式输入空闲超时治理**：
   - 现有 [`guest/agent/src/server.rs`](../../guest/agent/src/server.rs) 的 `next_input` 对所有流式输入统一施加 60 秒空闲超时，导致 `pty_open` 或带流式 stdin 的 `exec` 静置 60 秒即触发 `SIGKILL`（详见 §5.1）。本 RFC 通过收敛 guest 超时作用域根治该问题；同时文档标明：若连接旧版未升级的 guest 镜像，客户端需对长静置流式输入每 `<60s` 发送空续传帧（`data: b"", eof: false`）保活。
4. **`port_forward` 必须独立建连**：
   - `port_forward` 会将整条连接切换为无帧原始字节流，因此 SDK 的 `port_forward(port)` 必须始终通过 `Client` 新开一条专属 `GET /v1/sandboxes/:id/connect` 连接，完成 `{ready: true, eof: false}` 握手后返回原生双工流，并暴露独立写半关闭（`shutdown(SHUT_WR)` / `write_eof()` / `socket.end()`）。
5. **大数字与二进制保真**：
   - `fs_read`（`offset`、`bytes`）与 `fs_stat`（`size`）中由 guest 返回的十进制字符串大整数，Python 解析为 `int`，JS/TS 解析为 `bigint`（或安全范围内 `number` + 显式 `sizeBigInt` 字段，避免 >`2^53-1` 精度丢失）。
   - `fs_write` 大于 `64 KiB`（`protocol.ChunkSize`）时自动按首个带参帧（`eof=false`）+ 若干 `<= 64 KiB` continuation 帧（`method=""`, `params=nil`）分块发送，与 Go/Rust 协议保持一致。

### 3.3 错误体系与重试纪律

严格对齐 [Sandbox API](../sandbox-api.md#鉴权可选幂等与错误) 与 [Protocol](../../protocol/README.md#structured-failures)：

- **控制面错误 `SiloAPIError`**：包含 `status_code`、`code`（9 种稳定枚举）、`message`、`should_retry: bool | None`（精确保留三态：`True` / `False` / `None`）、`retry_after: float | None`。
- **数据面错误 `GuestRPCError`**：包含 `error_code`（`invalid` / `not_found` / `conflict` / `resource_exhausted` / `quiesced` / `unauthorized` / `internal`）、`message`、`params`。调用方按 `error_code` 分支，不依赖 `message` 文本。
- **传输与流错误**：`SiloTransportError`（连接中断、协议帧损坏、握手超时）、`StreamOverflowError`（复用连接上单个慢消费者溢出）。
- **严禁不安全的隐式重试**：
  - SDK 默认不自动重试任何请求。
  - 可选提供显式 `RetryPolicy`：仅当 `error.should_retry is True` 且请求为纯读 `GET` **或** 调用方显式提供了 `idempotency_key` 时才允许按 `retry_after` 退避重试；对 `result_unknown`、`should_retry is False`、`should_retry is None` 及所有 guest `exec` / 非幂等写操作绝对禁止自动重试。

### 3.4 Python SDK 设计（`sdk/python/`）

- **包信息**：PyPI 包名建议 `silo-sdk`，导入名 `silo`；要求 Python `>= 3.11`。
- **依赖控制**：仅依赖 `httpx`（控制面 HTTP/HTTPS 连接池与 TLS），数据面 `Upgrade: sandbox-v1` 使用标准库 `socket` + `ssl`（同步）和 `asyncio.open_connection`（异步）直接实现 HTTP/1.1 Upgrade 握手与半关闭，零额外 C 扩展或重框架依赖。
- **同步 + 异步双套 API**：
  - `SiloClient` + `SandboxConnection`（同步阻塞，读循环在独立后台线程运行，绝不因单流满队阻塞 socket）
  - `AsyncSiloClient` + `AsyncSandboxConnection`（原生 `asyncio`，读循环为轻量 `Task`，输出为 `AsyncIterator`）
- **类型与数据模型**：使用标准库 `@dataclass(frozen=True, slots=True)` + `TypedDict` / `Literal`，通过 `mypy --strict` 与 `ruff`。

示例（异步用法）：

```python
import asyncio
from silo import AsyncSiloClient, ClaimSandboxRequest, Policy, Shape

async def main() -> None:
    async with AsyncSiloClient("https://silo.example.com", token="tenant_...") as client:
        delivery = await client.claim(
            ClaimSandboxRequest(
                image="team/silo-guest:v1",
                shape=Shape(vcpus=2, memory_mib=1024, disk_mib=2048),
                policy=Policy(mode="proxy", allowed_hosts=["pypi.org"]),
            ),
            idempotency_key="job-42-claim",
        )
        sb = client.sandbox(delivery.sandbox.id, token=delivery.token)
        async with await sb.connect() as conn:
            await conn.fs_write("/home/sandbox/app.py", b"print('hello silo')\n")
            proc = await conn.exec("python3 /home/sandbox/app.py")
            async for chunk in proc.output():
                print(chunk.stream, chunk.data.decode(), end="")
            exit_code = await proc.wait()
            assert exit_code == 0

        ckpt = await sb.checkpoint(ttl_seconds=3600)
        forks = await client.fork_checkpoint(ckpt.id, count=4)
        await sb.release()

asyncio.run(main())
```

### 3.5 JavaScript / TypeScript SDK 设计（`sdk/js/`，同时支持 Node.js 与 Bun）

- **包信息与运行时基线**：npm 包名建议 `@silo/sdk`（或待定 scope）；同时一等支持 **Node.js `>= 20`** 与 **Bun `>= 1.2`**；TypeScript 5.x 严格模式；纯 ESM 导出并附完整 `.d.ts`（同时提供 `exports` 条件导出；Bun 原生直接执行 TS 源码，Node 消费编译后的 ESM 产物）。
- **零第三方运行时依赖，且绕开 Bun `node:http` Upgrade 兼容坑**：
  - **控制面**：默认使用标准 Web `fetch`（`redirect: "manual"`，与 Go `ErrUseLastResponse` 对齐，Node 20+ 与 Bun 1.2+ 原生一致），支持 `AbortSignal`；当调用方传入自定义 TLS（自签名 CA / mTLS 证书）时，走 `node:https` 或允许注入自定义 `fetch` 适配器。
  - **数据面（`Upgrade: sandbox-v1`）**：**不**依赖 `node:http.request` 的客户端 `'upgrade'` 事件（该事件在 Bun 兼容层存在自定义 Upgrade 挂起、预读 `head` 分割与半关闭行为差异等历史边界问题）；改为直接基于 **`node:net.connect({ allowHalfOpen: true })` / `node:tls.connect({ allowHalfOpen: true, ALPNProtocols: ["http/1.1"] })`** 发送标准 HTTP/1.1 Upgrade 请求并手写极简 `\r\n\r\n` 响应头解析器（与 Go [`sdk/client.go`](../../sdk/client.go) 及 Python SDK 完全同构）：
    1. 强制 `ALPNProtocols: ["http/1.1"]`，防止 HTTPS 端点协商到 HTTP/2 被服务端 `r.ProtoMajor != 1` 拒绝；
    2. 严格保留 `\r\n\r\n` 之后已读入的粘包字节并优先喂入 `sandbox-v1` 帧解码器；
    3. 显式开启 `allowHalfOpen: true`，使 `port_forward` 返回的原始双工流在 Node 与 Bun 下均稳定支持 `socket.end()` 独立写半关闭，而不会误杀反向读通道；
    4. 二进制数据统一使用标准 `Uint8Array`（跨运行时无 `Buffer` API 依赖泄漏）。
- **现代 JS 习惯**：所有异步操作支持 `AbortSignal`；流式命令与文件读写暴露 `AsyncIterable<ExecChunk>` / `AsyncIterable<Uint8Array>`；连接与句柄实现 `Symbol.asyncDispose`（支持 `await using`）。
- **测试矩阵**：单元测试与针对真实 `silo` 进程的集成测试在 CI 中分别以 `node --test` 与 `bun test` 双运行时运行。

示例（TypeScript 用法）：

```ts
import { SiloClient } from "@silo/sdk";

const client = new SiloClient({
  endpoint: "https://silo.example.com",
  token: process.env.SILO_TOKEN!,
});

const delivery = await client.claim(
  {
    image: "team/silo-guest:v1",
    shape: { vcpus: 2, memory_mib: 1024, disk_mib: 2048 },
    policy: { mode: "none" },
  },
  { idempotencyKey: "job-42-claim" },
);

const sb = client.sandbox(delivery.sandbox.id, { token: delivery.token });
await using conn = await sb.connect();

await conn.fsWrite("/home/sandbox/hello.txt", new TextEncoder().encode("hi\n"));
const proc = await conn.exec({ command: "cat /home/sandbox/hello.txt" });
for await (const chunk of proc.output()) {
  process.stdout.write(chunk.data);
}
const { exitCode } = await proc.wait();

const preview = await sb.preview({ port: 8000, ttlSeconds: 300 });
await sb.release();
```

### 3.6 Go SDK 同步对齐（增量、非破坏）

现有 Go [`sdk/client.go`](../../sdk/client.go) 已覆盖全部控制面路由，但缺少 `Preview` 与部分 Workload 2048 便捷方法（`Exec` 扩展参数、`Proc*`、`PTY*`、`Session*`、`Mkdir`、`Rename`）。可在保持现有公开函数签名与串行连接安全性不变的前提下，按同一契约增量补齐便捷封装，避免三语言能力长期漂移。

---

## 4. E2B SDK 兼容层详细设计（`internal/e2b`）

### 4.1 客户端接入与路由分流

未修改的官方 E2B Python / JS SDK 支持两种自托管接入方式：

1. **生产推荐（域名模式，官方未弃用路径）**：配合前置 TLS 与通配符证书（`api.<domain>` + `*.<domain>`），仅需配置：
   ```bash
   export E2B_API_KEY="tenant_xxxxxxxxxxxxxxxx"   # Silo tenant token
   export E2B_DOMAIN="silo.example.com"           # 对应 --e2b-domain=silo.example.com
   ```
   SDK 自动将控制面发往 `https://api.silo.example.com`，将 `envd` / 用户端口发往 `https://<port>-<sandboxID>.silo.example.com`。
2. **本地 / 内网单端口模式（无需泛域名与通配符证书；注意最新官方 SDK 中这两个变量已标 `@deprecated`）**：
   ```bash
   export E2B_API_KEY="tenant_xxxxxxxxxxxxxxxx"   # Silo tenant token
   export E2B_API_URL="http://127.0.0.1:8890"     # 指向 --e2b-listen
   export E2B_SANDBOX_URL="http://127.0.0.1:8890" # 单域头路由模式
   export E2B_HTTP_VERSION="1.1"                  # 明文 HTTP 下推荐显式指定 1.1（HTTPS 下默认 HTTP/2）
   ```

`--e2b-listen` 单监听器同时承载 Control Plane、Data Plane (`envd`) 与用户端口转发，按以下确定性优先级分流：

1. **数据面识别（优先）**：
   - 存在 `E2b-Sandbox-Id` 请求头（`E2B_SANDBOX_URL` 模式），取 `sandboxID = E2b-Sandbox-Id`、`port = E2b-Sandbox-Port`（默认 `49983`）；
   - 或配置了 `e2b-domain` 且 `Host` 匹配 `<port>-<sandboxID>.<e2b-domain>`（泛域名模式）。
   - 分流动作：
     - `port == 49983` → **`envd` 协议适配器**（ConnectRPC + `/files` + `/health` + `/envs`）。
     - `port != 49983`（`1..65535`）→ **用户端口 HTTP/WebSocket 反代**（调用 `Dataplane.Connect` + `port_forward`，复用类似 [`internal/api/data.go`](../../internal/api/data.go) 的隔离连接池与响应头清洗）。
2. **控制面识别**：其余请求按路径路由至 E2B Control REST 处理器（`/sandboxes*`、`/v2/sandboxes*`、`/health`）。
3. **HTTP/2 与 `h2c` 支持**：E2B 官方 SDK 使用 ConnectRPC 发起 unary、server-streaming 与 client-streaming 请求。`--e2b-listen` 在启用 TLS 时支持 HTTP/2（ALPN）与 HTTP/1.1；未启用 TLS 时利用 Go stdlib `http.Protocols`（`SetHTTP1(true)` + `SetUnencryptedHTTP2(true)`）同时支持 HTTP/1.1 与 `h2c`，确保本地无证书联调时 `StreamInput` 等流式接口同样畅通。

### 4.2 鉴权模型与安全不变量

| 通道 | E2B 请求凭证 | Silo 侧校验方式 | 权限边界 |
|---|---|---|---|
| Control REST (`/sandboxes*`) | `X-API-Key: <token>`（兼容 `Authorization: Bearer <token>`） | 直接交由 `Authenticator.Authenticate` | 必须为 `tenant`（或带 `X-Tenant-ID` 的 `root`）；禁止 sandbox token 调用控制面列表/创建 |
| `envd` Data Plane (`port == 49983`) | `X-Access-Token: <envdAccessToken>`（兼容 Basic Auth；预签名 `/files` URL 支持 `signature` + `signature_expiration`） | 校验域分离 HMAC `"e2b-envd-v1"` + `sandboxID` 匹配 + `creation_epoch` 匹配 | 仅构造单沙箱 `auth.Principal{TenantID, SandboxID}`，直接交由 `Dataplane.AdmitData` / `Dataplane.Connect` 实时核验租约、状态与 fence |
| 用户端口 (`port != 49983`) | 默认强制 `E2b-Traffic-Access-Token`（`e2b-traffic-v1`，由 `e2b-allow-public-ports=false` 签发）；或管理员显式开启 `e2b-allow-public-ports=true` 放行匿名访问 | 域分离 `e2b-traffic-v1` 不可用于 `envd:49983`；公开端口仅查非 `terminated` 沙箱并经 `Dataplane.ForwardPort` 准入 | 复用 `Dataplane` 租约/fencing/auto-resume 准入，不转发宿主敏感凭据 |

**`envdAccessToken` 签发格式（不静态封入可变 `deadline`）**：

```text
payload   = base64url(json({"s": sandbox_id, "t": tenant_id, "e": creation_epoch}))
signature = HMAC-SHA256(PreviewKeySet.Current, "e2b-envd-v1\x00" || payload)
token     = payload + "." + base64url(signature)
```

- **为何不将当前租约 `deadline` 编入静态过期字段 `x`**：官方 E2B SDK 在 `Sandbox.create(timeout=60)` 后缓存 `envdAccessToken`，随后调用 `sbx.set_timeout(600)`（`POST /sandboxes/{id}/timeout` 返回 `204 No Content`，无响应体）或依赖 `auto_renew` 续租时，**不会**再次调用 `/connect` 刷新内存中的 token。若把初始 `deadline` 硬编码进 token，第 61 秒起数据面请求会全部误拒。
- **实时租约安全性不降级**：`envdAccessToken` 仅证明“持有者获授权访问 `(tenant_id, sandbox_id, creation_epoch)` 这一特定沙箱实例”；每次数据面准入都必须经过 [`Dataplane.AdmitData`](../../internal/dataplane/admission.go) / `Dataplane.Connect` 实时核验 SQLite 中的 `State`、`Deadline`、`PausedUntil` 与 `Fenced`，并由后台租约回收器（`enforceLease`）实时关闭过期连接；沙箱 `Release` 后 `state="terminated"` 或重建后 `creation_epoch` 变更，旧 token 立即失效。
- **静态过期字段的适用范围**：仅 E2B `/files` 预签名分享 URL（`signature` + `signature_expiration`，使用独立域分离前缀 `"e2b-file-sig-v1"`）携带静态 `x`，与 `PreviewURL` 语义保持一致。
- **密钥与权限隔离**：复用 [`internal/dataplane/preview_keys.go`](../../internal/dataplane/preview_keys.go) 的节点私有密钥集（含 `Current` / `Previous` 离线轮换窗口），但使用独立域分离前缀，确保 `preview`、`envdAccessToken` 与文件预签名三类凭证绝不可互换；绝不将 `tenant` token 编入或加密入 `envdAccessToken`。

### 4.3 E2B Control Plane REST 映射

| E2B 路由 | Silo 映射 | 关键字段与语义转换 |
|---|---|---|
| `POST /sandboxes` | `Sandbox.Claim` | `templateID` → 按 §4.4 解析为 `TemplateID` 或 `Image+Shape`<br>`timeout`（默认 300s）→ `TTLSeconds`<br>`autoPause`（默认 `false`）→ `OnExpire: "pause" \| "kill"`<br>`envVars` → `Env`<br>`metadata` → `Metadata`（见 §5.2）<br>`allowInternetAccess` → `false` 映射 `Policy{Mode: "none"}`；`true`/省略使用节点 `e2b-default-policy`（见 §6）<br>响应 `201`: `{sandboxID, templateID, clientID: "silo", envdVersion: "0.5.2", envdAccessToken, trafficAccessToken?, domain?}` |
| `GET /v2/sandboxes`、`GET /sandboxes` | `Catalog.List` | 按 `state`（`running` / `paused`）与 `metadata` 精确键值过滤；支持 `limit` 与游标 `nextToken` 分页；按 `created_at DESC, id ASC` 稳定排序 |
| `GET /sandboxes/{sandboxID}` | `Catalog.Get` | 返回 E2B `SandboxDetail`（含 `sandboxID`, `templateID`, `state`, `startedAt`, `endAt`, `cpuCount`, `memoryMB`, `diskSizeMB`, `metadata`, `envdVersion`） |
| `DELETE /sandboxes/{sandboxID}` | 状态核对 + `Sandbox.Release` | 仅当释放前沙箱处于非 `terminated` 态时执行释放并返回 `204 No Content`；对象不存在或原已为 `terminated` 统一返回 `404`（注意 Silo 原生 [`release.go`](../../internal/sandbox/release.go) 对 `terminated` 幂等返回成功，适配层据此区分以对齐 E2B `Sandbox.kill()` 返回 `false` 语义） |
| `POST /sandboxes/{sandboxID}/timeout` | `Sandbox.SetLeaseTimeout`（内部重置接口） | 将租约截止时间重置为 `now + timeout`（允许缩短，受 `[1s, maxTTL]` 约束），返回 `204`（注意 Silo 公开 `/v1/sandboxes/:id/renew` 保持 [`lease.go`](../../internal/sandbox/lease.go) 只增不减语义不变，内部方法专门满足 E2B `set_timeout` 缩短超时测试场景；见 §6） |
| `POST /sandboxes/{sandboxID}/pause` | `Sandbox.Pause` | 成功返回 `204`；若已处于 `paused` 态按 E2B 语义返回 `409`（或以官方 SDK 测试用例为准） |
| `POST /sandboxes/{sandboxID}/connect` | `Catalog.Get` → 若 `paused` 则 `Sandbox.Resume` → 若传 `timeout` 则重置超时 | 重新签发 `envdAccessToken`，返回 `200`/`201` Sandbox 详情 |
| `POST /sandboxes/{sandboxID}/resume` | 同 `connect` | 兼容旧版 E2B SDK |

> **错误码映射**：Silo `not_found` → `404`；`invalid` → `400`；`forbidden` → `403`；`conflict` → `409`；`resource_exhausted` → `429`；`incompatible` → `422`；`temporarily_unavailable` / `result_unknown` → `503`；未认证请求在 E2B 路由返回 `401`，但**已认证租户访问他人或不存在的 `sandboxID` 仍严格返回 `404`**，不破坏跨租户防枚举不变量。

### 4.4 `templateID`、默认 `Shape` 与扁平配置兼容

E2B SDK 允许 `Sandbox.create()`（默认 `templateID = "base"`）或传入短别名（如 `"code-interpreter-v1"`），而 Silo `Claim` 区分 `tpl-*` 与 `image + shape`。兼容层按以下严格顺序解析：

1. **Silo 原生模板 ID**：若 `templateID` 以 `tpl-` 开头，直接作为 `ClaimSandboxRequest.TemplateID`（归属与存在性由 Silo 核验；跨租户返回 `404`）。
2. **节点配置别名映射（`e2b-templates`）**：查配置表中的显式条目：
   - 映射为 `{image, shape}`（可命中 Silo `(image, shape)` 的 BootCache 与 WarmPool 三级阶梯）；
   - 或映射为指定模板 ID。
3. **可选镜像引用直通**：仅当配置开启 `e2b-allow-image-refs: true` 且 `templateID` 为合法镜像引用时，搭配 `e2b-default-shape` 构造 `Claim(image, shape)`。
4. 其余未知 `templateID` 立即返回 `404`，绝不隐式猜测规格或拉取未授权镜像。

**配置格式遵循 Silo 现有扁平 Flag Schema**（见 [`internal/config/config.go`](../../internal/config/config.go) 的顶层 `schema.Lookup(name)` 精确校验与 [`cmd/silo/config.go`](../../cmd/silo/config.go) 的 `warm-targets` 风格）：

```yaml
# silo.yaml（严格扁平顶层键，同时支持 --e2b-* CLI flag 与 SILO_E2B_* 环境变量）
e2b-listen: "127.0.0.1:8890"
e2b-domain: ""                        # 可选：泛域名接入时配置，例如 "sandbox.example.com"
e2b-allow-image-refs: false
e2b-allow-public-ports: false         # fail-closed；设为 true 允许不带 token 直接访问 get_host(port)
e2b-default-shape: "2x1024x2048"      # VCPUSxMEMORY_MIBxDISK_MIB
e2b-default-policy: "none"            # fail-closed；可选 proxy 或显式配置出网白名单
e2b-default-allowed-hosts: []         # e2b-default-policy=proxy 时生效
e2b-templates:
  - alias: "base"
    image: "team/silo-guest:v1"
    shape:
      vcpus: 2
      memory_mib: 1024
      disk_mib: 2048
```

（若评审倾向统一升级 `internal/config` 支持嵌套 `e2b:` 块，详见 §6 问题 4。）

### 4.5 `envd` 数据面翻译（ConnectRPC + REST）

#### A. `process.Process` 服务映射与连接隔离

| E2B ConnectRPC 方法 | `sandbox-agent` 映射 | 关键行为与约束 |
|---|---|---|
| `Start`（server-streaming） | **后台且无需 stdin/PTY**：`exec {command, argv, cwd, env, detach: true}`<br>**前景或需 stdin**：`exec {command, argv, cwd, env}`<br>**带 `pty`**：`pty_open {command, argv, cwd, env, cols, rows}` | **显式序列化 `"argv": []`**：在 [`process.rs:124`](../../guest/agent/src/process.rs) 中，省略 `argv` 会走 `/bin/sh -c`，仅当存在 `"argv"` 数组字段（哪怕为空 `[]`）才执行直接 `execve`，适配层绝不可对 `argv` 使用 `omitempty`。<br>首帧发 `StartEvent{pid}`，输出帧发 `DataEvent{stdout\|stderr\|pty}`，终帧发 `EndEvent{exit_code, exited}`。 |
| `Connect`（server-streaming） | 独占连接调用 `proc_attach {process_id}` | 先按 `pid` 或 `tag` 查 `ProcessRegistry`（回退查 `proc_ps`）解析 `process_id`，转发回放与实时输出帧至 `EndEvent`。 |
| `List` | 共享短 RPC 连接调用 `proc_ps {}` | 返回受管进程列表，合并 `ProcessRegistry` 记录的 `cmd`/`args`/`tag`/`cwd`。 |
| `SendInput`（unary） / `StreamInput`（client-streaming） | 向 `ProcessRegistry` 持有的原 `exec`/`pty_open` 独占连接写入 continuation 帧 | `input.stdin` 或 `input.pty` 原始字节按 `<= 64 KiB` 切片写入（`eof=false`）；收到 EOF 标记时发送 `eof=true`（PTY 侧写 `VEOF`）。 |
| `SendSignal` | 共享短 RPC 连接调用 `proc_kill {process_id, signal}` | `SIGNAL_SIGTERM -> 15`，`SIGNAL_SIGKILL -> 9`。 |
| `Update` | 共享短 RPC 连接调用 `pty_resize {process_id, cols, rows}` | 校验 `1..4096` 尺寸范围。 |

**连接隔离与 `ProcessRegistry`（避免 30 秒连坐断连与 `Pause/Resume` 误杀）**：

1. **流式请求独占 vsock 连接，短 RPC 共享连接**：
   - 本地 `AF_VSOCK` 建连开销极低，且单 VM 支持 64 条并发 Workload 连接（[Protocol](../../protocol/README.md)）。
   - `internal/e2b` 为每个流式 `Start`、`Connect` 以及大文件 `GET/POST /files` **各自独占一条 `Dataplane.Connect` 连接**；仅对短平快 unary RPC（`proc_ps` / `proc_kill` / `pty_resize` / `fs_stat` / `fs_mkdir` / `fs_rename` / `fs_rm` / `info`）复用每沙箱 1 条轻量连接。
   - 这样单个慢 HTTP/2 流只会按自身 TCP/vsock 窗口背压，绝不会阻塞同沙箱其他命令、文件操作或 `SendSignal`/`Update` 控制指令，彻底消除 guest `mpsc(8)` + 30s 超时导致的连坐断连。
2. **后台无 stdin 进程走 `detach: true`**：
   - 官方 E2B `commands.run(cmd, background=True)` 在未请求 `stdin` 且非 PTY 时，直接映射为 `exec {detach: true}`（立刻拿到 `{process_id, pid}` 后释放 RPC 槽位，随后若客户端仍保持 `Start` 监听则用 `proc_attach` 转发输出）。
   - 收益：不占用 128 全局活跃 RPC 槽位，且遵循 [`process.rs:309`](../../guest/agent/src/process.rs) 的独立 `CancellationToken` 语义，**跨 `Pause` / `Resume` 与连接断开均可存活**。
3. **带 `stdin` / `pty` 进程由 `ProcessRegistry` 托管**：
   - 当请求带 `stdin=true` 或 `pty!=nil` 时，适配器将该独占连接的写端登记在 `ProcessRegistry[sandboxID][pid]`（受每沙箱上限约束，例如默认 16 个，为 64 连接上限留足余量），供 `SendInput` / `StreamInput` 写入。
   - 配合 §5.1 移除 `exec`/`pty_open` 的 60 秒无输入强杀，交互式 PTY 可长期静置不掉线；沙箱进入 `Pause` / `Release` / `Configure(fenced)` 时由 `Dataplane` 统一撤销底层连接并回收条目。
   - **已知边界**：`ProcessRegistry` 为进程内存态，不跨 `silo` 进程重启保留对旧前景进程的 `stdin` 写通道；前景/PTY 进程在 `Pause` 断开连接后不保留。
4. **E2B 模板镜像的 `/bin/bash` 前置说明**：
   - 官方 E2B SDK `commands.run("...")` 默认发送 `cmd: "/bin/bash", args: ["-l", "-c", "..."]`，而 Silo 最小镜像契约（[Guest README](../../guest/README.md)）仅要求 `/bin/sh`（且 Debian 的 `bash -l` 读取 `/etc/profile` 可能重置 `PATH`）。
   - 本 RFC 明确要求：配置在 `e2b-templates` 中供 E2B SDK 使用的镜像**必须包含 `/bin/bash`**，并在文档中提示 `bash -l` 对 `PATH` 的影响（建议在镜像 `/etc/profile.d/` 保留标准工具路径）。

#### B. `filesystem.Filesystem` 与 `/files` REST 映射

| E2B 接口 | `sandbox-agent` / Silo 映射 | 语义对齐细节 |
|---|---|---|
| `GET /files?path=...` | 独占连接 `fs_read {path}` | 流式转发 `64 KiB` chunk 到 HTTP 响应体；不存在返回 `404`。 |
| `POST /files?path=...`（`multipart/form-data`） | `fs_mkdir(dirname)` + 独占连接 `fs_write {path, mode: 0o644}` | 显式传 `mode: 0o644`（覆盖 [`fs.rs:182`](../../guest/agent/src/fs.rs) 默认的 `0600`，对齐 E2B 默认可读权限）；按 E2B 语义自动创建缺失父目录；受 Silo `1 GiB` 单文件上限约束。 |
| `filesystem.Filesystem/Stat` | `fs_stat {path}` | 将 `size`（十进制字符串）转 `int64`，映射 `FileType`（file/dir）、`mode`、`modified_time`。 |
| `filesystem.Filesystem/ListDir` | `fs_list {path}` | `depth <= 1` 单次 `fs_list`；`depth > 1` 在适配器层按广度优先有界递归（不跟随目录 symlink，上限受总条目 `10,000` 与深度上限保护，防止环路与 DoS）。 |
| `filesystem.Filesystem/MakeDir` | `fs_mkdir {path}` | 递归建目录，返回目标 `EntryInfo`。 |
| `filesystem.Filesystem/Move` | `fs_rename {path, destination}` | 透传原路径与目标路径；跨文件系统错误映射为 ConnectRPC `FailedPrecondition`/`InvalidArgument`。 |
| `filesystem.Filesystem/Remove` | `fs_rm {path, recursive: true}` | 不存在按 E2B 语义返回 `NotFound` 或幂等成功（以官方 SDK 断言校准）。 |
| `WatchDir` / `CreateWatcher` / `GetWatcherEvents` / `RemoveWatcher` | — | 返回 ConnectRPC `CodeUnimplemented`（`"file watching is not supported by silo"`）。 |
| `GET /health` | `info {}` | 仅在 `info` 握手成功时返回 `204`。 |
| `GET /envs` | `Dataplane.AdmitData` → `view.Env` | 直接复用 [`admission.go:100`](../../internal/dataplane/admission.go) 准入返回的 `view.Env`（即 `Settings.GuestEnv()`，已完成租约校验、自动唤醒与脱敏，绝不穿透调 `sandbox.LoadSettings`，也绝不返回宿主机真实秘密）。 |

#### C. 路径校验顺序与 `user` 参数安全约束

1. **路径校验（严禁先 `Clean` 再查 `..`）**：
   - E2B 允许绝对路径（如 `/tmp/a`、`/workspace/b`、`/home/sandbox/x`）与相对路径（相对默认 workload HOME `/home/sandbox`）。
   - **校验顺序必须为**：
     1. 拒绝空路径、含 NUL 字节路径、以及**原始路径任意分段包含 `..`**（无论绝对还是相对路径，防止先 `path.Clean("/home/sandbox/" + "../../etc/hosts")` 被静默折叠成 `/etc/hosts` 绕过检查）；
     2. 若为绝对路径，经无 `..` 词法规范化（去重复 `/` 与 `.`）后直接透传给 `sandbox-agent`；
     3. 若为相对路径，拼接 `/home/sandbox/` 后复核最终路径仍严格位于 `/home/sandbox` 目录树内。
2. **`user` / `username` 参数红线**：`sandbox-agent` 生产契约禁止 UID/GID 0（见 [Guest README](../../guest/README.md)）。
   - `user` 为空、`"user"` 或 `"sandbox"` → 映射到默认 workload 用户（UID 1000）。
   - `user` 为 `"root"` 或其他不存在用户 → **显式拒绝（`InvalidArgument` / `PermissionDenied`）**，绝不静默降权伪装成 root 成功。

### 4.6 E2B 官方 SDK 能力兼容总表

| E2B SDK 能力 | 支持级别 | 说明 |
|---|---|---|
| `Sandbox.create` / `connect` / `list` / `get_info` / `kill` / `pause` / `set_timeout` / `is_running` | **完整支持** | 直接映射 Silo 生命周期、超时重置与自动唤醒 |
| `Sandbox.get_host(port)` 访问沙箱内 HTTP/WS 服务 | **完整支持** | 经 `port_forward` 代理；支持 `E2B_SANDBOX_URL` 与可选泛域名模式 |
| `commands.run`（前景/后台/流式/cwd/envs/timeout） | **完整支持** | 模板镜像需含 `/bin/bash`；`user="root"` 显式拒绝；无 stdin 后台任务走 `detach: true` |
| `commands.list` / `kill` / `send_stdin` / `connect` | **支持（有边界）** | `send_stdin` 依赖单进程内 `ProcessRegistry`，不跨 `silo` 重启 |
| `pty.create` / `send_stdin` / `resize` / `kill` / `connect` | **支持（有边界）** | 真实 Linux PTY + `TIOCSWINSZ`；配合 §5.1 支持长静置；不跨 `Pause`/`silo` 重启 |
| `files.read` / `write` / `write_files` / `list` / `exists` / `get_info` / `make_dir` / `rename` / `remove` | **完整支持** | 写入默认 `0644`；先拦截 `..` 再归基 `/home/sandbox`；`list(depth>1)` 有界展开 |
| `files.watch_dir` | **不支持** | 返回 ConnectRPC `unimplemented` |
| E2B 模板远程构建 API / `e2b template build` | **不支持** | 请使用 Silo `POST /v1/templates` 或 OCI 镜像导入 |
| `@e2b/code-interpreter`（若镜像内置兼容服务） | **通过端口转发兼容** | 依赖镜像内服务监听 49999，非本 RFC 协议实现范围 |

---

## 5. 对 Silo 核心与 Guest 的最小必要变更

本 RFC 对既有核心的侵入严格控制在以下 4 项小而精准的变更，**零线缆格式破坏、零 `/v1` 破坏性变更、零 SQL Schema 破坏**：

### 5.1 `guest/agent`：仅对 `fs_write` 保留 60 秒流式输入空闲超时

- 对照 [`guest/agent/src/server.rs:290`](../../guest/agent/src/server.rs) 与 [`guest/agent/src/process.rs:339,379,398`](../../guest/agent/src/process.rs)：当前 `next_input` 硬编码了 60 秒无输入超时并在超时时触发 `token.cancel()` → `SIGKILL`。
- **精确修正**：将 `next_input` 拆分为 `next_upload_input`（保留 60 秒空闲超时，专用于 `fs_write` 防止半截上传长占槽位）与 `next_process_input`（仅等待 `out.cancel.cancelled()` 或 `input.recv()`，无 60 秒无输入强杀，专用于 `exec` 与 `pty_open`）。
- 进程生命周期仍由连接断开清理、宿主机租约回收器（`enforceLease`）及 `proc_kill`/`cancel` 兜底，不引入新的资源泄漏面，且**同时修复原生 Python/JS SDK 交互式 PTY 60 秒静置被杀的问题**。

### 5.2 可选 `Sandbox.Metadata`

E2B 的 `Sandbox.create(metadata={...})` 与 `Sandbox.list(query={"metadata": {...}})` 是 Agent 复用沙箱的核心原语，原生 Python/JS/Go 用户同样受益。

- **DTO 扩展**（`types/types.go`）：
  - `ClaimSandboxRequest`、`ClaimCheckpointRequest`、`ForkRequest` 新增可选字段 `Metadata map[string]string \`json:"metadata,omitempty"\``。
  - `Sandbox` 新增 `Metadata map[string]string \`json:"metadata,omitempty"\``（公开可见，区别于 `Env` 的 `json:"-"`，严禁存放敏感凭据）。
- **校验约束**：最多 32 个键值对；键非空、长度 `<= 64` 字节；值长度 `<= 256` 字节；序列化总大小 `<= 4 KiB`；均为合法 UTF-8。超限返回 `400 invalid`。
- **持久化**：首期存入现有 `sandboxes.settings` JSON 文档，零 SQL 表结构变更。

### 5.3 `internal/dataplane` 域分离能力签名与 `internal/sandbox` 内部超时重置

1. **复用 `PreviewKeySet` 域分离签名**：在 `internal/dataplane/` 中将现有 `previewMAC` / `verifyPreviewMAC` 抽象为带 `purpose` 标签的受控方法，供 `preview-v1`、`e2b-envd-v1` 与 `e2b-file-sig-v1` 共用同一套离线密钥轮换（[`ops.go:108`](../../internal/application/ops.go) 独占 `writer.lock` 轮换 + 重启生效，[`dataplane.go:86`](../../internal/dataplane/dataplane.go) 启动装载 `Current`/`Previous`，不引入在线热重载）。
2. **内部租约重置方法**：在 `internal/sandbox` 增加供适配层调用的内部超时设置入口（允许将 `Deadline` 重置为 `now + ttl`，仍受 `[1s, maxTTL]` 与活跃状态校验），公开 `POST /v1/sandboxes/:id/renew` 保持只增不减语义不变。

### 5.4 `ServeConfig` 新增扁平可选 `e2b-*` 配置项

在 [`cmd/silo/config.go`](../../cmd/silo/config.go) 按现有扁平 schema 风格新增 `e2b-listen`、`e2b-domain`、`e2b-allow-image-refs`、`e2b-default-shape`、`e2b-default-policy`、`e2b-default-allowed-hosts`、`e2b-templates`（附自定义 decode hook，复用 `internal/config` 严格未知键校验）。未设置 `e2b-listen` 时不初始化 `internal/e2b`、不绑定端口。

---

## 6. 开放问题与评审决策项

以下 6 项设计取舍需在实现前评审确认：

1. **E2B 兼容层部署形态**：
   - **选项 A（推荐）**：进程内可选 `--e2b-listen` 监听器（`internal/e2b`）。零额外跳数，直接复用 `PreviewKeySet` 签发单沙箱 `envdAccessToken`，无需为外置代理改造认证模型。
   - **选项 B**：独立二进制 `cmd/silo-e2b` 通过 HTTP 调用 `silo`。需要额外在 Silo `/v1` 新增“为既有沙箱签发/轮换短生命周期 sandbox capability token”接口，避免在代理侧封装 tenant token。
2. **E2B `allowInternetAccess` 缺省或为 `true` 时的出网映射**：
   - **选项 A（推荐）**：`allowInternetAccess: false` 强制映射 `Policy{Mode: "none"}`；`true` 或省略时使用管理员显式配置的 `e2b-default-policy`（默认 `none`，fail-closed），绝不隐式放开全网直连。
   - **选项 B**：允许配置 `e2b-default-policy=direct` + CIDR 模板，开启时 `allowInternetAccess: true` 映射到对应出网策略。
3. **E2B `SendInput` / `StreamInput` 是否新增 Guest `proc_stdin` RPC**：
   - **选项 A（推荐）**：首期仅按 §5.1 移除 `exec`/`pty_open` 的 60 秒无输入强杀，无新 RPC；无 stdin 后台进程走 `detach: true`，带 stdin/PTY 进程由宿主机 `ProcessRegistry` 持有独占连接写端。
   - **选项 B**：在 `guest/agent` 进一步新增 `proc_stdin {process_id}` RPC，使任意连接都能向受管进程写 stdin，彻底解耦 `Start` 连接生命周期。
4. **配置文件风格（扁平 vs 受控嵌套）**：
   - **选项 A（推荐）**：沿用现有扁平顶层键（`e2b-listen`、`e2b-templates` 等），零修改 `internal/config/config.go` 校验器，与 `warm-targets` 一致。
   - **选项 B**：扩展 `internal/config` 支持受控嵌套 `e2b:` 块并显式绑定扁平 CLI flag（`BindPFlag`）。
5. **E2B `set_timeout` 缩短超时的处理**：
   - **选项 A（推荐）**：按 §5.3 增加内部 `SetLeaseTimeout` 允许重置（包括缩短），确保与官方 E2B SDK 语义与测试用例完全一致，同时保持公开 `/v1/sandboxes/:id/renew` 只增不减。
   - **选项 B**：直接复用只增不减的 `Renew`，并在兼容总表显式声明不支持缩短超时。
6. **原生 SDK 包名、发版与 `Sandbox.Metadata` 存储**：
   - 确认 Python 包名（`silo-sdk` / import `silo`）与 npm 包名（`@silo/sdk` 或 `@woxqaq/silo-sdk`）及 monorepo 协同发版策略；确认 `Sandbox.Metadata` 存入 `sandboxes.settings` JSON（零 schema 变更，推荐）还是独立列。

---

## 7. 分阶段实施与验收矩阵

建议按 4 个独立可验证的阶段推进：

1. **阶段 A — Guest 输入超时收敛 + 跨语言 Wire 黄金基线 + 原生 Python / JS SDK**：
   - 在 `guest/agent` 将 60 秒无输入超时限定到 `fs_write`，补充 `pty_open` / `exec` 长静置与 `fs_write` 超时单元测试；
   - 提取 `protocol/testdata/wire_v1_golden.json`，在 Go 与 Rust 既有测试中接入；
   - 实现 `sdk/python/`（同步 `SiloClient` + 异步 `AsyncSiloClient`、背压安全的读循环、独占流与 `port_forward`、三态错误与可选重试）；
   - 实现 `sdk/js/`（TypeScript 严格类型、零运行时依赖、`node:net`/`node:tls` 原始 HTTP/1.1 Upgrade + `allowHalfOpen` + `head` 缓冲处理、`AsyncIterable`、`port_forward`，同时通过 Node.js 与 Bun 双运行时测试）；
   - 补齐 `just` 测试入口，针对真实 `silo` 进程（fake backend 夹具）跑通全量 Python / Node / Bun 集成测试。
2. **阶段 B — Silo 最小控制面扩展**：
   - 落地 `Sandbox.Metadata` 校验、持久化与返回；
   - 抽出 `dataplane` 域分离能力签名 helper，新增内部 `SetLeaseTimeout` 并补齐单测。
3. **阶段 C — `internal/e2b` 协议适配层**：
   - 实现 E2B Control REST、`e2b-templates` 解析、无静态 deadline 的单沙箱 `envdAccessToken`、`DELETE` 404 区分；
   - 实现 `envd` ConnectRPC（`process.Process` 显式 `"argv": []` + `detach: true` 后台分流、`filesystem.Filesystem` 路径先检 `..`）、`/files` REST（`mode: 0o644`）、`/health`、`/envs`（走 `Dataplane.AdmitData`）、每流独占连接 + `ProcessRegistry` 与非 49983 用户端口代理；
   - 接入 `cmd/silo/config.go`（扁平 `e2b-*` 键）与 `internal/application/` 可选 `--e2b-listen` 启停与优雅关闭。
4. **阶段 D — 官方 E2B SDK 黑盒契约套件与文档收敛**：
   - 使用**真实未修改的官方 `e2b` Python SDK 与 JS SDK（分别在 Node.js 与 Bun 下）** 对 `silo --e2b-listen` 执行黑盒端到端验证；
   - 更新 `docs/sandbox-api.md`、`docs/silo-control.md` 与 `README.md`。

### 核心验收矩阵

| 领域 | 验收场景 | 可观察结果 |
|---|---|---|
| **跨语言帧一致性** | Go、Rust、Python、Node.js、Bun 共同执行 `wire_v1_golden.json`（规范化帧头编码字节一致；多键 `params` / `<>&` / 非 ASCII UTF-8 解码等价；截断与越界长度报错） | 规范化向量全端字节一致；复杂 JSON 全端解码结构等价；非法/截断帧均触发明确错误并终止连接 |
| **原生 SDK 传输与背压** | 在 Python、Node.js 与 Bun 下分别执行：`101` 同包粘包首帧；复用连接中 RPC #1 故意不消费输出并持续注入大流量，同时在同连接发送 `cancel` / `info`；打开交互 PTY 静置 `>65s` 后再发输入；`port_forward` 半关闭写端 | `head` 字节不丢失；RPC #1 触发单流溢出而不阻塞 `cancel` 与连坐断连；PTY 静置超 60s 仍存活且正常响应；`port_forward` 独立建连且半关闭后可读完对端余下数据 |
| **原生 SDK 错误与重试** | 在 Python、Node.js 与 Bun 下模拟 `429` (`Should-Retry: true`, `Retry-After: 1`)、`409` (`false`)、`503 result_unknown` (`false`)、`500`（无头） | 精确还原三态 `should_retry`；开启 `RetryPolicy` 时仅在带 `Idempotency-Key` 的 `true` 场景重试，绝不重试 `result_unknown` 或 `exec` |
| **E2B 生命周期与续租** | 官方 E2B SDK 执行 `create(timeout=30)` → `set_timeout(120)` → 等待 `>35s` 后继续 `commands.run`（复用原缓存 token）→ `set_timeout(3)` 验证缩短后过期/自动暂停 → `connect` 自动唤醒 → `kill` → 再次 `kill` | 续租后原 `envdAccessToken` 持续有效；缩短超时如期触发到期/自动暂停；`connect` 透明恢复；首次 `kill` 返回 `true`（`204`），二次 `kill` 返回 `false`（`404`）且旧 token 失效 |
| **E2B 进程、PTY 与并发隔离** | `commands.run(background=True)` 跨 `Pause`/`Resume` 存活；`pty.create()` 静置 `>65s` 后 `send_stdin`/`resize`；一个慢消费大输出流与同沙箱并发 `commands.run` / `files.stat` 同时执行；无参可执行文件调用验证显式 `"argv": []` | 后台无 stdin 任务走 `detach` 且恢复后仍在；PTY 超 60s 不被强杀；慢流独占 vsock 连接不影响同沙箱并发命令与控制调用；退出后 `ProcessRegistry` 句柄计数归零 |
| **E2B 文件、环境与端口** | 读写相对路径（归基 `/home/sandbox`）、绝对路径（`/tmp/a`、`/workspace/b`）、多块大二进制文件；检查新建文件权限为 `0644`；尝试 `../../etc/hosts` 相对逃逸与 `/tmp/../etc/hosts`；调用 `GET /envs`（含 `credentials_version` 沙箱）；`watch_dir`；`get_host(8000)` | 读写字节与 `0644` 权限准确；含 `..` 路径在 `Clean` 前即被拒绝；`GET /envs` 经 `AdmitData` 仅返回脱敏占位符；`watch_dir` 返回 `unimplemented`；用户端口反代正常 |
| **安全隔离与离线密钥轮换** | 跨租户 API Key 访问他人 `sandboxID`；用 A 沙箱 `envdAccessToken` 访问 B 沙箱或调控制面；传 `user="root"`；离线执行 `RotatePreviewKeys` 后重启 `silo` 验证轮换前 token，再次轮换并重启验证彻底失效 | 跨租户一律 `404`；跨沙箱/跨面 token 被拒；`user="root"` 显式报错；单次离线轮换+重启窗口内旧 token 平滑有效，二次轮换+重启后立即失效 |
