# Silo 架构对标总结与强化清单（WORKAROUND & Roadmap）

> 基于对 **CubeSandbox**（v0.8 / v0.9 演进期）、**CocoonStack**（9 仓库分层体系）两套 MicroVM Agent Sandbox 方案的架构剖析，结合对当前 **Silo** 源码与契约文档的直接审查整理而成。用于记录**当前已知短板与临时约束（Workarounds）**、**按优先级排序的强化清单**，以及**明确不引入的反模式**。

---

## 1. 参考项目架构速览与对标

| 维度 | CubeSandbox | CocoonStack | Silo（当前现状） |
|---|---|---|---|
| **定位** | 面向 AI Agent 的集群级 MicroVM 沙箱平台（E2B 兼容） | 分层解耦的多仓库 MicroVM & Agent Sandbox 技术栈 | 强安全、强一致的单节点 MicroVM 沙箱引擎与控制面 |
| **状态存储** | SQL + Redis（Cluster）+ 节点本地状态 | `cocoon` SQLite/JSON + 可选 PG + `memberlist` gossip / K8s L3 APIService | 单机独占 `0600` SQLite（`WriteTx` 单写者）+ Tombstone + `Reconciler` |
| **虚拟化与镜像** | `containerd` + `CubeShim`（进程内链接 RustVMM）+ OCI 合成 ext4（`pmem0/1/2` + `virtio-blk`） | `cocoon` CLI（CH fork / Firecracker）+ 多层只读 EROFS + `cow.raw` | 同进程 `internal/host/ch`（CH fork）+ `go-erofs` 单 `fsmeta` lower + `upper.raw` |
| **客体代理** | 双层：`cube-agent`（vsock ttrpc）+ `envd`/`cube-envd`（49983） | 双层：`cocoon-agent`（:1024）+ `silkd`（:2048，exec/fs/tree/watch/git/lsp） | 单二进制 `sandbox-agent`：Control `2046` / Workload `2048` 走 AF_VSOCK |
| **网络与出网** | 固定 IP + TC eBPF（`CubeVS`）+ TPROXY → OpenResty（`CubeEgress`） | 默认 `net=none` 走 vsock 2049/2050 代理；离线 Root CA + 节点 Intermediate CA | `none` / `proxy`（vsock 2049/2050 + MITM 注入）/ `direct`（原子 `inet engine_policy` nftables） |
| **快照与存储** | 全量/增量/Soft-dirty + FS-only + TTL；v0.9 弃用 `CubeS3lvol` 转投 JuiceFS COW | CH fork COW 保页缓存 + KVM dirty logging `diff` 增量快照 + `archive` 冷归档 | 全量 `vm.snapshot` + `MAP_PRIVATE` COW 恢复 + `/proc/PID/maps` 强校验 |

### Silo 必须保留的核心优势（演进底线）

1. **单写者状态一致性与故障隔离**：独占 SQLite `WriteTx` + Tombstone + 启动 `Reconciler` + 单对象 `quarantined`（[docs/architecture.md](docs/architecture.md)），天然避免 SQL / Redis / 节点文件跨存储漂移。
2. **控制面与宿主效果层闭环**：同进程协调 `internal/sandbox/` 与 `internal/host/`，避免 `sandboxd → CLI` 跨层割裂，使 `direct` 模式也能严格执行 `NIC off → policy → activate → NIC on` 闭环而不必禁用 pause/fork。
3. **Fail-Closed 出网与凭据边界**：[internal/egress/README.md](internal/egress/README.md) 的强制私网/元数据/NAT64 拦截、**审计落盘先于凭据注入**、响应体/头反射脱敏、`configure` 期 `fenced=1` 围栏，以及 [docs/network-policy.md](docs/network-policy.md) 的原子 netlink 规则集 hash 校验。
4. **低攻击面客体边界**：EROFS 多设备共享 + 单二进制 `sandbox-agent`，Control（`2046`）与 Workload（`2048`）端口硬隔离，无网卡即可完成 exec / fs / PTY / `port_forward`。

---

## 2. 强化清单总览

| 优先级 | 编号 | 项目 | 来源 |
|---|---|---|---|
| **P0** | 2.1 | 克隆热路径消除重复全量 SHA-256 扫描 | CocoonStack 对标 / 代码自审 |
| **P0** | 2.2 | Egress MITM PKI 持久化与重启接管连续性 | CocoonStack 对标 |
| **P0** | 2.3 | Preview 签名密钥持久化（防重启全量失效） | Silo 代码自审 |
| **P0** | 2.4 | 出网审计日志保留/清理策略（防写满磁盘致 503） | Silo 代码自审 |
| **P0** | 2.5 | 升级 Cloud Hypervisor Fork 与增量 / 脏页快照 | CocoonStack & CubeSandbox |
| **P1** | 2.6 | 批量 `Fork`（1–32 分支）并发启动与激活 | Silo 代码自审 |
| **P1** | 2.7 | FS-only 快照与快照 TTL 自动回收 | CubeSandbox |
| **P1** | 2.8 | 网络与磁盘 QoS 精细化（`virtio-net` / 按规格与租户 / proxy 限速） | CubeSandbox |
| **P1** | 2.10 | `quarantined` 隔离对象管理面处置闭环（防宿主配额泄漏） | Silo 代码自审 |
| **P1** | 2.11 | 网关穿透与预览增强（Workload WebSocket 封装 & Preview 子域名模式） | Silo 代码自审 |
| **P1** | 2.12 | Egress 协议能力补齐（MITM WebSocket / 连接复用评估 / Direct 内网豁免与 IPv6） | Silo 代码自审 |
| **P2** | 2.9 | Warm Pool 在线动态调参与并发补池 | CocoonStack |
| **P2** | 2.13 | OCI 镜像导入能力扩展（`zstd`、突破 16 层、内置 Registry Pull、并发导入） | Silo 代码自审 |
| **P2** | 2.14 | 受管独立持久化数据卷（Managed / Dataset Volumes） | CubeSandbox & CocoonStack |
| **P2** | 2.15 | 内存回收（`virtio-balloon`）与可写盘空间回收（DISCARD / `fstrim`） | Silo 代码自审 / CocoonStack |
| **P2** | 2.16 | 可观测性（`/metrics`）、有界控制台日志与生命周期 Webhook | CubeSandbox & CocoonStack |
| **P2** | 2.17 | 安全运维治理（Token/TLS 热轮换、API 限流、SQLite 长期维护） | Silo 代码自审 |
| **P2** | 2.18 | 快照冷归档（Archive）与跨机导入导出 | CocoonStack |
| **P2** | 2.19 | 单模板动态规格扩容（低优先 / 有条件） | CubeSandbox |
| **P3** | 2.20 | Guest 轻量无 `systemd` 直启模式与进程/会话边界加固 | Silo 代码自审 |
| **P3** | 2.21 | Guest Workload 协议增量原语（tar-stream `tree_*`、`fs_watch`、restart policy） | CocoonStack & CubeSandbox |
| **P3** | 2.22 | 多语言 SDK、MCP Server 与外围薄 E2B 兼容层 | CocoonStack & CubeSandbox |
| **P3** | 2.23 | 未来多节点扩展路径（`memberlist` Mesh / K8s L3 APIService） | CocoonStack |

---

## 3. 详细条目与 Workaround 说明

### P0：确定性缺陷、线上故障隐患与热路径性能

#### 2.1 克隆热路径重复全量 SHA-256 扫描
- **现状定位**：[internal/sandbox/vm.go](internal/sandbox/vm.go#L216-L247) 与 [internal/host/storage/restore_linux.go](internal/host/storage/restore_linux.go#L63-L105)（以及 `prepare` / `PublishFile` / `SyncMaterials`，见 [restore_linux.go](internal/host/storage/restore_linux.go#L208-L291)）。
- **当前影响 / Workaround**：每次 `startClonedVM` 都会对 `config.json`、`state.json`、`disk.raw`、`memory-ranges` 重复执行多轮全量 SHA-256 校验（`VerifyRestoreSourceFiles` → `PrepareClone` → `PublishFile` → `SyncMaterials`）。这会把本应十余毫秒的 hardlink + reflink 克隆拖慢至数百毫秒乃至秒级，同时强制把整块 `memory-ranges` 灌入宿主机页缓存，削弱按需缺页与高密度共享优势。
  - *临时约束*：当前依赖 Warm Pool 掩盖在线克隆延迟。
- **强化方案**（结合 `AGENTS.md` 受控私有状态目录原则）：
  - 快照封存发布后在受控目录内只读不可变，克隆热路径改为校验目录与文件 inode 身份 `(dev, ino, size, mtime)`，移除热路径上的重复全量内容哈希；
  - 将全量 SHA-256 保留在**快照封存发布、外部导入、`siloctl admin doctor` 与离线巡检**阶段。

#### 2.2 出网 MITM 的 PKI 持久化与重启接管连续性（真实缺陷）
- **现状定位**：[internal/egress/manager.go](internal/egress/manager.go#L163) 在 `egress.New()` 时调用 `newCA()` 仅在内存中生成临时 CA；[protocol/README.md](protocol/README.md#L77) 仅通过 `SSL_CERT_FILE` 等环境变量向 guest 注入 `/run/sandbox-ca.pem`。
- **当前影响 / Workaround**：
  1. Silo daemon 重启并接管存活的 `proxy` 模式 VM 后，新进程签发的 MITM leaf 证书与 guest 内原有 `/run/sandbox-ca.pem`（及已启动长驻进程的 CA pool）不匹配，导致存量 VM 的 HTTPS 出网断链失败；
  2. 忽略 `SSL_CERT_FILE` 等环境变量的二进制/运行时无法透明工作。
  - *临时约束*：当前重启 daemon 后需要重建或重新激活 `proxy` 模式 sandbox 才能恢复 HTTPS MITM。
- **强化方案**（参考 CocoonStack）：
  - 引入**持久化 Root CA + 节点级 Intermediate CA**，私钥仅存放在节点私有 `credentials/` 目录下（遵循 `AGENTS.md`：绝不入 SQLite、离线备份或 guest）；
  - Root 证书支持预埋入基础镜像系统信任库，实现 daemon 重启不断链，同时允许 Intermediate CA 按需轮换而不影响存量快照与存活 VM。

#### 2.3 Preview 签名密钥非持久化（重启后全量失效）
- **现状定位**：[internal/dataplane/service.go](internal/dataplane/service.go#L64-L66) 与 [service.go](internal/dataplane/service.go#L85-L101) 在进程启动时通过 `newProcessKey()` 生成随机内存密钥。
- **当前影响 / Workaround**：即使 daemon 重启后无缝接管存活 VM，所有已签发且仍在 lease 有效期内的 Preview URL 都会立刻返回 404。
  - *临时约束*：重启 daemon 后上层业务必须重新调用 `POST /v1/sandboxes/:id/preview` 签发新链接。
- **强化方案**：将 `previewKey` 持久化到节点私有 `credentials/`（同属节点私有秘密，不入 SQLite 与离线备份），支持主/备双密钥窗口以实现无感轮换。

#### 2.4 出网审计日志只轮转、不清理（磁盘写满致全线 503）
- **现状定位**：[internal/dataplane/audit.go](internal/dataplane/audit.go#L169-L196)。
- **当前影响 / Workaround**：`AuditLog` 达到 `maxBytes` 后会归档为只读 `0400` 的 `audit-000000000000000N.jsonl`，但代码中没有任何归档份数上限、保留时间或 GC 回收逻辑。长期高吞吐运行会静默打满磁盘；由于 `AuditRecord` 是 fail-closed 的，落盘失败将直接导致所有带凭据出网请求全部返回 503。
  - *临时约束*：当前必须依赖宿主机外部运维脚本/cron 手动采集并清理历史归档文件。
- **强化方案**：增加可配置的最大归档份数 / 最大总占用字节数策略，或提供受控的管理面归档回收/对接外部日志采集后的确认清理机制。

#### 2.5 升级 Cloud Hypervisor Fork 与增量 / 脏页快照
- **现状定位**：[deploy/host/cloud-hypervisor-revision](deploy/host/cloud-hypervisor-revision) 与 [internal/host/ch/cloudhypervisor_linux.go](internal/host/ch/cloudhypervisor_linux.go#L28) 当前锁在 `a02b114bd`；[internal/sandbox/capture.go](internal/sandbox/capture.go) + [internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L336) + [internal/host/storage/capture_linux.go](internal/host/storage/capture_linux.go#L269) 每次 `vm.snapshot` 均为全量写出与全量哈希。
- **当前影响 / Workaround**：高频 `checkpoint` / `pause` / `fork` 的冻结窗口与磁盘写放大均与整机 RAM 成正比；并发 COW 恢复存在大 folio 预读放大。
- **强化方案**（参考 CocoonStack CH fork & CubeSandbox Soft-dirty）：
  - 评估并同步 CocoonStack CH fork 中的关键补丁（更新 build receipt 与 compatibility ID）：
    1. 移除 COW 恢复映射的 `MADV_HUGEPAGE`（`b70cb1515`，并发克隆恢复 p50 显著下降）；
    2. 基于 KVM dirty logging 的 `diff` 增量快照序列（`f9080ab58`、`a550676a0`）；
    3. COW 克隆再捕获保页缓存共享（`d5acf6684`）、`virtio-balloon` 释放页匿名重映射（`0b17a447d`）、`io_uring` `-EAGAIN` 重试（`e1a1f5fed`）。
  - 在基底不变时利用 pagemap / soft-dirty 或 CH `diff` 仅写出脏页到 reflink 目标，继续保留现有 `/proc/PID/maps` COW 核验不变量。

---

### P1：生命周期、并发吞吐、资源 QoS 与运维闭环

#### 2.6 批量 `Fork`（1–32 分支）完全串行启动与激活
- **现状定位**：[internal/sandbox/fork.go](internal/sandbox/fork.go#L215-L244)。
- **当前影响 / Workaround**：DB 配额与资源行已在前序单事务中一次性原子预留，但随后 `startClonedVM` → `activateVM` → `persistVMRunning` → `UpdateSandboxRunning` 在单 `for` 循环内逐个串行执行。AI Agent 树搜索/并行评测一次 fork 16–32 个分支时，延迟线性放大。
- **强化方案**：改为有界并发 worker 池（如 4–8 并发度），配合 `errgroup` + context cancellation，任一分支失败立即中止其余分支并执行现有 `rollbackBatch`。

#### 2.7 FS-only 快照与快照 TTL 自动回收
- **现状定位**：当前所有 checkpoint 都强绑定内存状态、固定 `Shape` 与 CH 兼容性 ID；`snapshots` 表无过期字段，仅靠人工取消发布或无引用 GC 清理。
- **当前影响 / Workaround**：无法跨 `Shape` 变更规格重启，升级内核/CH 后旧 checkpoint 难以复用；实验性快照容易长期堆积。
  - *临时约束*：跨规格或升级后需手工导出工作区文件并重新冷启动。
- **强化方案**（参考 CubeSandbox）：
  - 新增 `mode=fs-only` 快照（仅持久化 `disk.raw`，不抓内存，恢复时冷启动），低成本支持长期保留工作区、**跨规格切换**与 CH/内核升级复用；
  - 为 published checkpoint 增加可选 `ttl_seconds` / `expires_at`，复用 [internal/gc](internal/gc) 与 `SnapshotPins` / `backing_snapshot_id` 引用保护自动回收。

#### 2.8 网络与磁盘 QoS 精细化（防多租户 Noisy Neighbor）
- **现状定位**：[internal/host/ch/disks.go](internal/host/ch/disks.go#L14-L43) 已有 `virtio-blk` 令牌桶，但仅支持 daemon 级默认值；[internal/host/ch/client.go](internal/host/ch/client.go#L104-L112) 的 `netConfig` 尚未接入 CH 的 `rate_limiter_config`；`egress` proxy 目前主要限制并发连接数，缺少带宽/吞吐限流。
- **强化方案**（参考 CubeSandbox）：
  - 在 `netConfig` 补充 `rate_limiter_config`（带宽 + PPS 令牌桶）；
  - 将磁盘与网络 QoS 配置提升到 `Shape` 或租户配额策略中，支持按规格/租户差异化限流；
  - 为 `egress` proxy 增加每 sandbox / 每租户吞吐限速。

#### 2.10 `quarantined` 隔离对象缺少管理面处置闭环（宿主配额泄漏风险）
- **现状定位**：[internal/sandbox/reconcile.go](internal/sandbox/reconcile.go#L76-L145)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go#L602-L637)、[internal/api/management.go](internal/api/management.go)。
- **当前影响 / Workaround**：管理 UDS 目前仅有 `import` 和 `gc` 两个动作，没有查看/清理 `quarantined` 对象的能力；且若某 sandbox 绑定的 `vms` 行损坏导致 `loadVM` 失败，`Release` 会把 sandbox 标 `terminated`，但损坏的 `quarantined` VM 行不会被标 `deleting`，其 `host_bytes`/`host_memory_mib`/`host_vcpus` 会永久占压宿主预算。
  - *临时约束*：出现隔离对象后需人工排查宿主机并直接介入 SQLite 清理。
- **强化方案**：在管理 UDS 与 `siloctl admin` 中补齐 `quarantine list / inspect / purge` 命令；`purge` 在核验宿主 VMM 进程已死或显式强制确认后，安全回收目录与 DB 行并释放宿主容量。

#### 2.11 传输协议与网关穿透：Workload WebSocket 封装 & Preview 子域名模式
- **现状定位**：[internal/api/data.go](internal/api/data.go#L37-L50)（`connectSandbox`）与 [internal/api/data.go](internal/api/data.go#L166-L237)（`preview`）。
- **当前影响 / Workaround**：
  1. `GET /v1/sandboxes/:id/connect` 强制 `r.ProtoMajor == 1` + 自定义 `Upgrade: sandbox-v1` + `Hijack`，穿过标准 L7 反向代理（Nginx/Envoy/ALB/Cloudflare HTTP/2）时容易被拦截；
  2. Preview 仅支持路径前缀 `/preview/<cap>/`，且硬编码剥离 `Cookie`/`Set-Cookie`/`Authorization` 并设 `ResponseHeaderTimeout: 30s`，导致 Vite/Next.js（根绝对路径 `/assets/...`）、Jupyter/code-server（依赖 Cookie/WebSocket）和 SSE 应用难以正常预览。
  - *临时约束*：当前 `connect` 需直连 Silo 或专用 TCP/HTTP1.1 透传入口；Preview 仅适用于无状态、支持相对路径的简单 HTTP 服务。
- **强化方案**：
  - 为 `sandbox-v1` 增加薄 **WebSocket binary 传输封装**（保留原 raw upgrade）；
  - Preview 支持可选的**独立子域名 Host 路由模式**（`<cap>.preview.example.com`）与可配置的 WebSocket/SSE/Cookie 透传策略。

#### 2.12 Egress 协议能力补齐（MITM WebSocket / 连接复用 / Direct 内网豁免与 IPv6）
- **现状定位**：[internal/egress/README.md](internal/egress/README.md#L67-L80)、[docs/network-policy.md](docs/network-policy.md#L13-L17)。
- **当前影响 / Workaround**：
  1. `proxy` 模式 MITM 仅支持 HTTP/1.1 且强制拒绝 HTTP Upgrade（WebSocket）与 HTTP/2 / gRPC，导致 Agent 无法连 Realtime WebSocket API 或 gRPC 上游；
  2. `proxy` 模式完全禁用上游 keepalive 连接池，每次请求重做 DNS + TCP + TLS 握手，高频调用延迟偏高；绑定 secret 时彻底禁用 SOCKS5 且强制 `Accept-Encoding: identity` 拒绝压缩响应；
  3. `direct` 模式仅支持 IPv4 静态 CIDR（最多 256 条），且缺少类似 `proxy` 模式管理员级的 `AllowPrivateCIDRs` 豁免出口。
- **强化方案**：在保持 fail-closed 原则前提下，分阶段支持 MITM 隧道内 WebSocket 升级、按 host 隔离 SOCKS5 与带凭据 HTTP 规则、可选流式解压脱敏，以及管理员可控的 `direct` 私有 CIDR 豁免与 IPv6 双栈支持。

---

### P2：镜像生态、存储/内存效率、可观测性与治理

#### 2.9 Warm Pool 在线动态调参与并发补池（由 P1 降级）
- **现状定位**：[internal/sandbox/warm_pool.go](internal/sandbox/warm_pool.go) 的 `warmTargets` 仅在启动时静态传入，且 `MaintainWarmPool` 串行补池。
- **当前影响 / Workaround**：变更热点模板预热池大小需重启 daemon；大池高突发流量下串行补池可能追不上消耗速率。
  - *降级原因*：随着 **2.1**（热路径去全量 SHA-256）、**2.2**（PKI 持久化）与 **2.3**（Preview 密钥持久化）落地，按需 golden 克隆延迟与 daemon 无缝重启代价均已大幅降低，单机现阶段并非刚需。
- **强化方案**（参考 CocoonStack，精简边界）：仅在高频热切换模板或大池突发流量场景下，通过管理 UDS / API 在线更新 `warmTargets`、在 `Claim`/调参后事件唤醒并有界并发补池；**默认不做** post-clone warmup（需绕行 `quiesced` 状态且写脏页破坏 COW 内存共享）与 `warm_max` 自适应水位。

#### 2.13 OCI 镜像导入能力扩展（现代镜像兼容性与并发度）
- **现状定位**：[docs/image-materialization.md](docs/image-materialization.md#L93)、[docs/image-materialization.md](docs/image-materialization.md#L124)、[internal/host/erofs/plan.go](internal/host/erofs/plan.go#L86-L128)、[internal/image/service.go](internal/image/service.go#L81)。
- **当前影响 / Workaround**：
  1. 仅支持本地 OCI layout 目录导入，无内置远端 Registry Pull（需外部用 `skopeo`/`crane` 预拉取）；
  2. **拒绝 `zstd` 压缩层**（现代 BuildKit/Docker 镜像越来越普遍）；
  3. **硬上限 16 层**（大量常规 Python/Node/AI 镜像超过 16 层，需外部预先 squash）；
  4. `image.Service.Import` 持有全局单把 `s.mu.Lock()`，多镜像导入完全串行。
- **强化方案**：补齐 `zstd` 层解压支持；针对超过 16 层的镜像在导入阶段提供自动合并/分层打包选项；将全局导入锁细化为按 digest/layer 的键锁；按需增加受控的 Registry Pull 客户端（含私有仓库凭据接入）。

#### 2.14 受管独立持久化数据卷（Managed / Dataset Volumes）
- **现状定位**：目前只有随 sandbox 生灭的 `upper.raw`，缺少跨 sandbox 持久复用或只读共享的数据卷（代码仓缓存、依赖缓存、模型权重/数据集）。
- **强化方案**（参考 CubeSandbox Volume 约束 & CocoonStack Dataset Volume）：
  - 在单机内优先落地受管 Volume 资源（独立 DB 表 + 引用计数防误删 + 受控根目录路径校验），初期不引入复杂外部 CSI 插件生态；
  - 只读共享卷采用只读 `virtio-blk` / EROFS，读写卷采用独占 `virtio-blk` 或受控 `virtiofsd`；
  - **强一致性边界**：明确外部卷不在 VM 内存快照一致性范围内，挂载外部可写卷的实例显式禁止 `fork` / `checkpoint`。

#### 2.15 内存回收（`virtio-balloon`）与可写盘空间回收（DISCARD / `fstrim`）
- **现状定位**：[internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L171-L202)、[internal/host/ch/disks.go](internal/host/ch/disks.go#L63-L70)。
- **当前影响 / Workaround**：长驻沙箱释放的大块空闲内存无法主动返还宿主机；沙箱内构建再删除临时大文件后，稀疏 `upper.raw` 不会通过 discard/punch-hole 收缩，导致后续 `pause`/`checkpoint` 快照体积虚高。
- **强化方案**：配合 CH fork 升级接入 `virtio-balloon`（含 free-page reporting / 匿名重映射补丁），并为 `upper.raw` 评估启用 `discard` 或在 `quiesce`/`capture` 前执行受控 `fstrim`。

#### 2.16 可观测性、有界控制台日志与生命周期事件
- **现状定位**：已有 [internal/dataplane/audit.go](internal/dataplane/audit.go)（JSONL 出网审计）、`GET /v1/status`、`siloctl admin doctor`；[internal/host/ch/cloudhypervisor_linux.go](internal/host/ch/cloudhypervisor_linux.go#L64-L66) 默认 `ConsoleMode="Null"` 防写爆磁盘，但启动排障较盲；无标准指标暴露与事件推送。
- **强化方案**（参考 CubeSandbox & CocoonStack）：
  - **Prometheus `/metrics`**：暴露宿主机容量水位、cold/golden/warm 三层交付命中率与耗时直方图、capture/pause 耗时、COW 内存占比、每 VM cgroup CPU throttling / memory current、egress 放行/拒绝/注入计数、GC 清理量与 `quarantined` 计数；
  - **有界 Guest 控制台日志**：实现按 VM 限额（如 1–4 MiB）的环形/轮转日志捕获器，兼顾磁盘安全边界与排障可见性；
  - **轻量生命周期 Webhook / 事件流**：遵循“仅观察已提交状态、有界队列、幂等事件 ID、投递失败不回滚主业务”原则，上报 `on_expire=pause/kill`、透明唤醒与 `quarantined` 事件。

#### 2.17 安全运维治理：Token / TLS 热轮换、API 限流与 SQLite 长期维护
- **现状定位**：[cmd/silo/main.go](cmd/silo/main.go#L94-L104)、[cmd/silo/main.go](cmd/silo/main.go#L221-L227)、[internal/auth/authentication.go](internal/auth/authentication.go#L40-L67)、[internal/api/http.go](internal/api/http.go)、[internal/store/state_linux.go](internal/store/state_linux.go#L157-L160)。
- **当前影响 / Workaround**：
  1. `root` token 与服务端 TLS 证书只在启动时加载，无热重载；租户仅存单个 `token_digest`，轮换瞬间会立即踢掉存量客户端；
  2. HTTP API 层无每租户/每 IP 速率限制与认证失败防爆破；重同步端点（`builds`/`fork`）耗时较长时无异步进度查询；
  3. SQLite WAL 缺少周期性 `PRAGMA wal_checkpoint(TRUNCATE)` 兜底，`terminated` 历史 sandbox 行无自动清理策略。
- **强化方案**：支持 `SIGHUP` 热重载 TLS 证书与 admin token；租户支持双 token 过渡窗口；增加 API 入口分级限流；在维护周期加入有界 WAL checkpoint 与 `terminated` 记录 TTL 归档清理。

#### 2.18 快照冷归档（Archive）与跨机导入导出
- **现状定位**：`pause` 产生的 sleep snapshot 与 published checkpoint 均常驻本地磁盘。
- **强化方案**（参考 CocoonStack `sandboxd archive` & `cocoon` 导出）：
  - 支持将冷快照分代上传至对象存储或共享存储，完成后原子切换 metadata 并释放本地磁盘空间，唤醒时拉回；
  - 支持稀疏 PAX tar 格式的快照导入/导出，解决本地容量上限与跨机迁移，同时不破坏单机 SQLite 核心。

#### 2.19 单模板动态规格扩容（低优先 / 有条件）
- **现状定位**：[internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L172-L175) 固定 `BootVCPUs == MaxVCPUs`，[internal/host/storage/cow_linux.go](internal/host/storage/cow_linux.go#L86) 严格禁止 `HotplugSize` 与多 zone。
- **当前 Workaround**：短期优先使用 **2.7 FS-only 快照** 满足跨规格需求，避免动摇静态单 zone 私有 COW 拓扑校验。
- **强化方案**（参考 CubeSandbox）：仅当确有“同一热快照在线交付多档规格”需求时，再审慎引入受控 `max_vcpus` + ACPI 内存热插槽，并同步扩展 `ValidateCOWTopology`。

---

### P3：Guest 运行时打磨、开发者生态与远期多节点演进

#### 2.20 Guest 轻量无 `systemd` 直启模式与进程/会话边界加固
- **现状定位**：[guest/README.md](guest/README.md#L17-L23)、[guest/README.md](guest/README.md#L55)、[guest/README.md](guest/README.md#L75)、[protocol/README.md](protocol/README.md#L93-L113)。
- **当前影响 / Workaround**：
  1. `sandbox-init` 硬编码最终 `exec /usr/lib/systemd/systemd --system`，提高了复用标准容器镜像（Alpine/Python/Node 官方镜像）的改造成本，也增加了冷启动时间；
  2. 子进程调用 `setsid()` 脱离进程组可逃逸单次 RPC 清理；持久 `session` 写死 `/bin/sh` 且依赖保留 `fd 3`。
- **强化方案**：支持可选的轻量直启模式（由 `sandbox-init`/`sandbox-agent` 直接承担 PID 1 与僵尸回收，`systemd` 改为按需开启）；评估客体内 per-RPC cgroup 或 `PR_SET_CHILD_SUBREAPER` 收口逃逸进程；支持 `session_create` 选择 shell（如 `/bin/bash`）。

#### 2.21 Guest Workload 协议增量原语
- **现状定位**：[protocol/README.md](protocol/README.md) 已覆盖 `exec`、持久 `session`、PTY、基础 `fs_*` 与 `port_forward`。
- **强化方案**（参考 CocoonStack `silkd` & CubeSandbox `cube-envd`）：
  - **流式目录树推送/拉取（tar-stream `tree_push` / `tree_pull`）**：替代上层拼装 `exec tar`，自带路径穿越边界与传输大小限制；
  - **文件变更监听（`fs_watch`）**：带 ready-ack，服务 Coding Agent 与热重载场景；
  - **可选异常自动重启策略（restart policy）**。

#### 2.22 多语言 SDK、MCP Server 与外围薄 E2B 兼容层
- **现状定位**：目前仅有 Go [sdk/](sdk/) 与 `siloctl`。
- **强化方案**（参考 CocoonStack & CubeSandbox）：
  - 基于现有 HTTP + `sandbox-v1` 帧协议补齐 **Python（优先纯 stdlib）与 TypeScript SDK**，共享 Go/Rust 跨语言 golden wire fixtures；
  - 提供 **MCP Server** 方便直接接入各类 Coding Agent；
  - 如有存量框架接入需求，在 Silo 外围提供薄 **E2B 兼容 HTTP 适配层**，保持 Silo 原生 API 简洁稳定。

#### 2.23 未来多节点扩展路径（按需规划，不侵入单机核心）
- **中小规模无中心 Mesh**（参考 CocoonStack `memberlist`）：在 Silo 外围通过 gossip 广播各节点热池与剩余容量，入口按归属节点重定向/转发，活跃 VM 状态仍由各节点本地 SQLite 独占管理。
- **K8s 大规模集群**（参考 `sandbox-operator`）：采用 **L3 聚合 APIService** 模式，由聚合层 scatter-gather 各 Silo 节点库存，避免把每个活跃 Sandbox 写入 etcd。

---

## 4. 明确不引入的反模式（Non-Goals）

1. **不引入 `containerd + Shim v2 + 双 guest agent`**：这是 CubeSandbox 为复用容器生态承担的复杂度，Silo 的 EROFS + 单二进制 `sandbox-agent` 路线更轻量且安全边界更清晰。
2. **不在单机阶段拆分 `SQLite + Redis` 多存储**：会直接破坏 Silo 单写者事务一致性与确定性崩溃恢复的核心工程优势。
3. **不自研 SPDK / NVMe-oF 块存储（如 `CubeS3lvol`）**：资源与运维成本过高（CubeSandbox 自身也已在 v0.9 弃用并转向 JuiceFS/对象存储）；跨机共享应优先基于对象存储/共享文件系统 + 兼容性校验。
4. **不做控制面与 VMM 引擎的跨进程 CLI 割裂**：避免出现类似 CocoonStack 因 `sandboxd → cocoon CLI` 分层而被迫限制 `direct`/bridge 模式快照与休眠能力的问题。

---

## 5. 落地记录

### 2.1 克隆热路径消除重复全量 SHA-256 扫描（已完成）

- **快照封存记录 inode 身份**：
  - [internal/fsutil/fs_linux.go](internal/fsutil/fs_linux.go) 新增 `FileStat`（`(dev, ino, mode, size, mtime)`）与 `StatOf`。
  - [internal/sandbox/capture.go](internal/sandbox/capture.go) 与 [internal/sandbox/models.go](internal/sandbox/models.go) 在捕获发布阶段执行全量 SHA-256 与 `storage.SealTree`（`0444` 只读封存）后，经 `storage.StatCaptureFiles` 将 4 个产物（`config.json`、`state.json`、`disk.raw`、`memory-ranges`）的 `FileStat` 持久化到 `SnapshotManifest.FileStats`。
- **热路径改为 inode 身份校验**：
  - [internal/host/storage/snapshot_artifacts_linux.go](internal/host/storage/snapshot_artifacts_linux.go) 新增 `VerifyRestoreSourceIdentity`，仅校验快照目录与 4 个封存产物的 `(dev, ino, mode, size, mtime)` 与内存大小，不读取或重算大文件内容哈希。
  - [internal/host/storage/restore_linux.go](internal/host/storage/restore_linux.go) 与 [internal/sandbox/vm.go](internal/sandbox/vm.go) 在 `PrepareClone`、`CopyFile`、`PublishFile`、`SyncMaterials` 中去除克隆热路径上的重复 SHA-256 扫描：源文件与 `memory-ranges` hardlink 仅复核精确 `FileStat` 身份，可写盘与私有配置/状态文件做拷贝、fsync 与原子发布。
- **全量 SHA-256 保留到封存发布与离线巡检**：
  - [internal/sandbox/reconcile.go](internal/sandbox/reconcile.go) 新增 `VerifyReadySnapshots`，[internal/application/management.go](internal/application/management.go) 新增 `InspectStateReport`，[cmd/silo/doctor.go](cmd/silo/doctor.go) 在 `silo --mode doctor` 中执行全部 `ready` 快照的完整 `VerifyRestoreSourceIdentity` + `VerifyRestoreSourceFiles`（全量 SHA-256 与 COW 拓扑校验）。
  - 契约文档同步更新：[docs/engine-integration.md](docs/engine-integration.md)。
- **测试与验证**：
  - [internal/host/storage/restore_linux_test.go](internal/host/storage/restore_linux_test.go) 与 [test/component/sandbox_capture_test.go](test/component/sandbox_capture_test.go) 覆盖热路径克隆校验、篡改检测与 `doctor` 离线全量哈希巡检。

### 2.2 Egress MITM PKI 持久化与重启接管连续性（已完成）

- **两级持久化 PKI（Root CA + 节点 Intermediate CA）**：
  - [internal/egress/tls.go](internal/egress/tls.go) 与 [internal/egress/manager.go](internal/egress/manager.go) 引入 `SigningAuthority`（`GenerateRootCA`、`IssueIntermediateCA`、`ParseSigningAuthority`、`NeedsIntermediateRenewal`）；MITM leaf 证书由节点 Intermediate CA 签发并在 TLS 握手时携带 `[leaf, intermediate]` 完整链；向 guest 注入的 `/run/sandbox-ca.pem` 固定为稳定 Root CA，保证 daemon 重启接管及 Intermediate CA 轮换不断链。
  - [internal/store/credentials_linux.go](internal/store/credentials_linux.go) 在节点私有 `<StateDir>/credentials/pki/`（目录 `0700`、证书与私钥均 `0600`，`O_NOFOLLOW` 防符号链接逃逸）持久化 PKI 材料，严格不入 SQLite、离线备份或 guest。
  - [internal/application/egress_pki.go](internal/application/egress_pki.go)、[internal/application/app.go](internal/application/app.go) 与 [internal/application/egress_callbacks.go](internal/application/egress_callbacks.go) 实现自管 PKI 初始化/到期自动轮换，以及外置离线 Root + 节点 Intermediate 加载（`--egress-root-ca`、`--egress-intermediate-cert`、`--egress-intermediate-key`）。
- **运维入口与基础镜像预埋**：
  - [cmd/silo/config.go](cmd/silo/config.go) 与 [cmd/silo/main.go](cmd/silo/main.go) 新增 `--mode export-egress-ca`（仅导出公开 Root CA PEM）与 `--mode rotate-egress-ca`（在不改动 Root CA 前提下轮换节点 Intermediate CA）。
  - [image/Dockerfile](image/Dockerfile) 与 [justfile](justfile) 新增 `EGRESS_ROOT_CA_PEM` / `egress_root_ca` 构建参数，支持将 Root CA 预埋进基础镜像系统信任库（`update-ca-certificates --fresh`），解决忽略 `SSL_CERT_FILE` 的二进制/运行时信任问题。
  - 契约文档同步更新：[internal/egress/README.md](internal/egress/README.md)、[docs/silo-control.md](docs/silo-control.md)。
- **测试与验证**：
  - [internal/egress/tls_test.go](internal/egress/tls_test.go)、[internal/store/credentials_linux_test.go](internal/store/credentials_linux_test.go)、[cmd/silo/config_test.go](cmd/silo/config_test.go) 与 [test/component/dataplane_proxy_socket_linux_test.go](test/component/dataplane_proxy_socket_linux_test.go) 覆盖 PKI 持久化、离线 Root 校验、Intermediate 轮换及 daemon 重启接管后存量 `proxy` VM 的 HTTPS MITM 连续性。

### 2.3 Preview 签名密钥持久化与双密钥轮换窗口（已完成）

- **包边界收口（`internal/store/credential` + 领域归属）**：
  - 新增 [internal/store/credential](internal/store/credential/store_linux.go) 专注 `<StateDir>/credentials/` 文件型机密存储边界（提供按命名空间的 `ReadFile`/`WriteFile`/`CreateFile`/`DeleteFile`/`ListFiles` 安全私有文件原语，统一 `0700`/`0600`/`O_NOFOLLOW`/属主校验/原子写与 `fsync`，并管理 `sandboxes/` 与 `secrets/`）；`internal/store` 回归纯 SQLite + `writer.lock` + 离线备份白名单（仅导出 `credentials/sandboxes/`）。
  - Egress PKI 四文件布局收拢回 [internal/application/egress_pki.go](internal/application/egress_pki.go)，直接复用 `credential.Store` 通用原语。
- **零配置持久化与双密钥窗口**：
  - [internal/dataplane/preview_keys.go](internal/dataplane/preview_keys.go) 拥有 `PreviewKeySet`、`PreviewKeyStore` 窄接口及 `ReadPreviewKeys`/`EnsurePreviewKeys`/`RotatePreviewKeys`，首次启动零配置自动生成 32 字节 HMAC 主密钥并原子落盘到节点私有 `<StateDir>/credentials/preview/keys.json`（不入 SQLite、离线备份或 guest）。
  - [internal/dataplane/service.go](internal/dataplane/service.go)、[internal/dataplane/preview.go](internal/dataplane/preview.go) 与 [internal/application/app.go](internal/application/app.go) 接入持久化密钥集：新签发 Preview URL 始终使用 `Current` 主密钥，验签同时接受 `Current` 与上一轮保留的 `Previous` 备份密钥，未通过仍统一返回 `404`。
- **离线轮换入口与契约文档**：
  - [internal/application/preview_keys.go](internal/application/preview_keys.go)、[cmd/silo/config.go](cmd/silo/config.go) 与 [cmd/silo/main.go](cmd/silo/main.go) 新增 `--mode rotate-preview-key`（持 `writer.lock` 生成新主密钥并将旧主密钥降级为 `Previous`；连续执行两次可立即彻底吊销旧密钥）。
  - 契约文档同步更新：[docs/architecture.md](docs/architecture.md)、[docs/silo-control.md](docs/silo-control.md)、[docs/engine-integration.md](docs/engine-integration.md)、[internal/store/README.md](internal/store/README.md)。
- **测试与验证**：
  - [internal/store/credential/store_linux_test.go](internal/store/credential/store_linux_test.go)、[internal/store/backup_linux_test.go](internal/store/backup_linux_test.go)、[internal/dataplane/preview_keys_test.go](internal/dataplane/preview_keys_test.go)、[test/component/api_data_test.go](test/component/api_data_test.go) 与 [cmd/silo/config_test.go](cmd/silo/config_test.go) 覆盖通用私有文件原语安全边界、离线备份排除、双密钥生成/轮换/吊销及 daemon 重启接管后 Preview URL 连续性。

### 2.4 出网审计日志有界保留与防洪限流（已完成）

- **进程内有界归档清理**：
  - [internal/dataplane/audit.go](internal/dataplane/audit.go) 将 `OpenAuditLog` 参数收敛为 `AuditOptions`（`MaxBytes` 默认 16 MiB、`MaxArchives` 默认 16 份、可选 `MaxAge` 默认 0 不按时间淘汰），启动扫描 `scanAuditArchives` 校验归档名与常规文件属性并按编号升序追踪。
  - 在 `rotateLocked()`（新建活跃段之前先行释放空间与 inode）、`OpenAuditLog()`（收紧配置或重启后立即生效）以及新增的 `AuditLog.Prune()`（由 [internal/application/reconcile.go](internal/application/reconcile.go) 在 `RunOnce` 周期维护中调用，无到期项时零 I/O）统一执行 `pruneArchivesLocked()`：按编号从旧到新清理超限或过期的只读 `0400` 归档，并**始终至少保留最新 1 份归档**以维持重启后单调递增编号连续性；单次删除失败记录 warn 并留待下次重试，不因清理抖动阻断已落盘的当前审计记录。
- **每 Sandbox `deny` 审计防洪与字段裁剪**：
  - 新增独立无外部依赖限流包 [internal/limiter/limiter.go](internal/limiter/limiter.go)（`TokenBucket`，提供 `Allow` / `AllowAt`），并在 [internal/egress/manager.go](internal/egress/manager.go) 为每个 `binding` 装配令牌桶限制 `deny` 审计速率（默认 `10/s`、`burst 100`，可通过 `Options.DenyAuditRate` / `Options.DenyAuditBurst` 配置），避免失陷 guest 刷爆审计轮转把合法 `inject` 审计挤出保留窗口或拖慢全局 `fsync`；`inject` 与 `allow` 事件永不限流，`inject` 继续保持严格 fail-closed。
  - 审计字段在凭据脱敏之后再按 UTF-8 边界裁剪 `Host`（上限 253 字节）与 `Method`（上限 32 字节），防止超长字段撑大单条记录或截断绕过脱敏。
- **配置与文档**：
  - [cmd/silo/config.go](cmd/silo/config.go)、[cmd/silo/main.go](cmd/silo/main.go) 与 [internal/application/app.go](internal/application/app.go) 新增 `--audit-max-archives`（`SILO_AUDIT_MAX_ARCHIVES`）与 `--audit-max-age`（`SILO_AUDIT_MAX_AGE`），拒绝负值并透传至 `AuditLog`。
  - 契约文档同步更新：[internal/egress/README.md](internal/egress/README.md)、[docs/silo-control.md](docs/silo-control.md)。
- **测试与验证**：
  - [internal/limiter/limiter_test.go](internal/limiter/limiter_test.go)、[internal/dataplane/audit_test.go](internal/dataplane/audit_test.go)、[internal/egress/audit_limit_test.go](internal/egress/audit_limit_test.go) 与 [cmd/silo/config_test.go](cmd/silo/config_test.go) 覆盖令牌桶突增/补桶/封顶/倒退时钟/并发、份数上限淘汰、重启后编号单调性、启动/周期 `MaxAge` 淘汰且保底最新归档、symlink 归档拒绝、每 sandbox `deny` 限流隔离（不影响 `inject`/`allow` 及兄弟 sandbox）、脱敏后裁剪与配置多来源解析。

### 2.6 批量 `Fork`（1–32 分支）并发启动与激活（已完成）

- **节点级有界并发 + `errgroup` Fail-Fast 取消 + 等待退出再回滚**：
  - [internal/sandbox/service.go](internal/sandbox/service.go) 与 [internal/application/app.go](internal/application/app.go) 新增 `Options.ForkConcurrency`（未显式设置时按宿主机 CPU 自适应 `clamp(NumCPU*2/3, 4, 32)`，上限 `32`）并在 `sandbox.Service` 维护节点级共享信号量 `forkSem`，避免多租户并发 `Fork` 压垮宿主机 CPU/IO。
  - [internal/sandbox/fork.go](internal/sandbox/fork.go) 将分支启动与激活拆分为 `startForkBranches`（`errgroup.WithContext` 配合 `forkSem` 并发执行 `startClonedVM` → `activateVM`，首个失败立即取消派生 context 并阻塞等待全部在途 worker 退出）、`commitForkBranches`（全部成功后在单个 `WriteTx` 原子提交所有分支的 `UpdateVMRunning` + `UpdateSandboxRunning`，消除 64 次写事务竞争与中间态 `running` 暴露）与 `rollbackForkBranches`（单事务批量标记 `terminated`/`deleting` 后有界并发清理 VM，并兜底清理 `direct` 策略与 egress 绑定）。
- **宿主网络层并发加固**：
  - [internal/host/net/netns_linux.go](internal/host/net/netns_linux.go) 为 `ensureNetNSRunDir()` 加锁，避免首次并发建 netns 叠加重复 `/run/netns` bind mount；
  - [internal/host/net/nft_linux.go](internal/host/net/nft_linux.go) 为 `hostAdmissionSetElem()` 加锁，序列化并发 `direct` 激活对宿主机共享表 `inet sandbox_engine` 的集合变更。
- **文档与测试**：
  - 同步更新 [docs/sandbox-architecture.md](docs/sandbox-architecture.md)。
  - [test/component/sandbox_lifecycle_test.go](test/component/sandbox_lifecycle_test.go) 修复既有失败用例的并发计数竞争，并新增跨请求节点级并发上限、批量原子可见性，以及失败即时取消、等待在途 worker 退出和 `direct` 策略/egress 绑定零泄漏回滚用例。

### 验证记录

- `nix build .#silo --no-link`：通过（`vendorHash` 未变化）。
- `just lint`（`golangci-lint run ./...`）：通过，0 issues。
- `go vet ./...`：通过。
- `just test-native`（`nix develop` + `TMPDIR=/tmp SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./... -count=1 -timeout=5m`）：全部通过，无 SKIP。
- `go test -race ./test/component -run "TestFork" -count=5`：5 轮全通过。
- `just kernel-host-policy`：真实 Linux 命名空间 `TestHostPolicyRootlessNetwork` 与 `TestHostPolicyRootlessCgroup` 全部通过。
- `just integration`：真实 Rust `unix_fixture` + `bin/silo` / `bin/siloctl` 黑盒测试全部通过。
- `just e2e-guest-image`（私有 24 GiB `tmpfs`、`TMPDIR=/tmp/silo-gi`、Cloud Hypervisor `a02b114bd` + Linux `6.18.56` + 新建 `build/guest` 与 `build/guest-rootfs`）：`TestGuestOCIFileViewAndCOW` 全部通过（16.95s：`layered-erofs-v1` 7.97s、`merged-oci-erofs-v1` 7.52s），无 SKIP。
- `just e2e-runtime`（`TMPDIR=/tmp`、`SANDBOX_RUNTIME_IO_MAX="259:0 rbps=268435456 wbps=134217728 riops=20000 wiops=10000"`、直接由 `image/Dockerfile` 导出的 11 层含双空层 OCI layout）：`TestSiloRuntimeSuite` 全部通过（131.32s：`adoption` 12.32s、`lifecycle` 33.24s、`provisioning` 16.84s、`network-direct` 39.83s、`network-proxy` 3.98s，512 MiB RAM / 640 MiB VMM cgroup 限制、0 swap），无 SKIP。
- 未重跑（未改动 Rust/跨 UID 捕获路径，见历史记录）：`cargo test`、`just kernel-capture-isolation`。
