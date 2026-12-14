# Silo 架构对标总结与强化清单（WORKAROUND & Roadmap）

> 基于对 **CubeSandbox**（v0.8 / v0.9 演进期）、**CocoonStack**（9 仓库分层体系）、**Microsandbox**（v0.7.8+ 本地优先/云端双态运行时）、**E2B**（`e2b-runtime` 云原生多节点 Firecracker 运行时）四套 MicroVM Agent Sandbox 方案的架构剖析，结合对当前 **Silo** 源码与契约文档的直接审查整理而成。用于记录**当前已知短板与临时约束（Workarounds）**、**按优先级排序的强化清单**，以及**明确不引入的反模式**。

---

## 1. 参考项目架构速览与对标

| 维度 | CubeSandbox | CocoonStack | Microsandbox | E2B（`e2b-runtime`） | Silo（当前现状） |
|---|---|---|---|---|---|
| **定位** | 面向 AI Agent 的集群级 MicroVM 沙箱平台（E2B 兼容） | 分层解耦的多仓库 MicroVM & Agent Sandbox 技术栈 | Daemonless 本地优先 + 云端可嵌入 MicroVM 运行时（Linux/macOS/Windows） | 云原生多节点 Firecracker 沙箱平台（控制面/数据面分离、流量透明唤醒） | 强安全、强一致的单节点 MicroVM 沙箱引擎与控制面 |
| **状态存储** | SQL + Redis（Cluster）+ 节点本地状态 | `cocoon` SQLite/JSON + 可选 PG + `memberlist` gossip / K8s L3 APIService | 每 VM 独立 `msb` 进程 + 共享 SQLite 目录 + 文件锁 + 崩溃前滚 journal | PostgreSQL（+ River 队列）+ Redis（运行态/路由/幂等/限流/P2P）+ ClickHouse + GCS/S3 | 单机独占 `0600` SQLite（`WriteTx` 单写者）+ Tombstone + `Reconciler` |
| **虚拟化与镜像** | `containerd` + `CubeShim`（进程内链接 RustVMM）+ OCI 合成 ext4（`pmem0/1/2` + `virtio-blk`） | `cocoon` CLI（CH fork / Firecracker）+ 多层只读 EROFS + `cow.raw` | 进程内 `msb_krun` + `libkrunfw`；逐层 EROFS + `fsmeta` 拼成单 VMDK（无 16 层上限）+ ext4/qcow2 滚转链 | 自研 `e2b-firecracker` fork（`use_memfd`/`use_sync_wp`/`virtio-mem`/`acpi_poweroff`）+ 用户态 NBD COW 盘与分层模板构建 | 同进程 `internal/host/ch`（上游 CH `v55.0` 官方静态版）+ `go-erofs` 单 `fsmeta` lower + `upper.raw` |
| **客体代理** | 双层：`cube-agent`（vsock ttrpc）+ `envd`/Rust 版 `cube-envd`（49983，cgroup v2 隔离） | 双层：`cocoon-agent`（:1024）+ `silkd`（:2048，exec/fs/tree/watch/git/lsp） | 单静态 Rust `agentd`（默认 PID 1，可选 handoff `systemd`），双端口 `virtio-console` + 按 Exec 信用流控 | 单 Go 二进制 `envd`（:49983，Connect RPC + REST），支持同 PID `execve` 热升级与离线 jailed `debugfs` 替换 | 单二进制 `sandbox-agent`：Control `2046` / Workload `2048` 走 AF_VSOCK |
| **网络与出网** | 固定 IP + TC eBPF（`CubeVS`）+ TPROXY → OpenResty（`CubeEgress`） | 默认 `net=none` 走 vsock 2049/2050 代理；离线 Root CA + 节点 Intermediate CA | 进程内 `smoltcp` + Tokio TCP/UDP/TLS/DNS 中继；HTTP/1.1+HTTP/2+WS MITM + 编码防外泄与 `BlockAndTerminate` | 槽位 netns + slot nftables + 宿主 O(1) 集合 nftables + 三端口 SNI/Host TCP 代理；`iam.tokens` 身份与占位符出网注入 | `none` / `proxy`（vsock 2049/2050 + MITM 注入）/ `direct`（原子 `inet engine_policy` nftables） |
| **快照与存储** | 全量/`SparseFull`/`PagemapAnon`/Soft-dirty + FS-only（`FIFREEZE`）+ TTL；v0.9 弃用 `CubeS3lvol`，转向 JuiceFS COW 与自研 `Cubestor` 混合块存储 | CH fork COW 保页缓存 + KVM dirty logging `diff` 增量快照 + `archive` 冷归档 | cgroup v2 `WorkloadLatch` 冻结 + 同代次捕获 + VMGenID/时钟确认后再解冻；内容寻址 `MemoryManifest` + `memfd` 本地热分叉 + `.msb` 增量归档 | UFFD 懒加载内存 + Sync-WP 后台 CoW 导出 + `skip_thaw` Prefetch Harvest + 4 KiB 去重 `.header` diff 链 + P2P 优先级迁移 + Deferred Rootfs Export | 全量 `vm.snapshot` + `MAP_PRIVATE` COW 恢复 + `/proc/PID/maps` 强校验 |

### Silo 必须保留的核心优势（演进底线）

1. **单写者状态一致性与故障隔离**：独占 SQLite `WriteTx` + Tombstone + 启动 `Reconciler` + 单对象 `quarantined`（[docs/architecture.md](docs/architecture.md)），天然避免 SQL / Redis / 节点文件跨存储漂移。
2. **控制面与宿主效果层闭环**：同进程协调 `internal/sandbox/` 与 `internal/host/`，避免 `sandboxd → CLI` 跨层割裂，使 `direct` 模式也能严格执行 `NIC off → policy → activate → NIC on` 闭环而不必禁用 pause/fork。
3. **Fail-Closed 出网与凭据边界**：[internal/egress/README.md](internal/egress/README.md) 的强制私网/元数据/NAT64 拦截、**审计落盘先于凭据注入**、响应体/头反射脱敏、`configure` 期 `fenced=1` 围栏，以及 [docs/network-policy.md](docs/network-policy.md) 的原子 netlink 规则集 hash 校验。
4. **低攻击面客体边界**：EROFS 多设备共享 + 单二进制 `sandbox-agent`，Control（`2046`）与 Workload（`2048`）端口硬隔离，无网卡即可完成 exec / fs / PTY / `port_forward`。

---

## 2. 强化清单总览

| 优先级 | 编号 | 状态 | 项目 | 来源 |
|---|---|---|---|---|
| **P0** | [2.1](#item-2-1) | ✅ [已完成](#landed-2-1) | 克隆热路径消除重复全量 SHA-256 扫描 | CocoonStack 对标 / 代码自审 |
| **P0** | [2.2](#item-2-2) | ✅ [已完成](#landed-2-2) | Egress MITM PKI 持久化与重启接管连续性 | CocoonStack 对标 |
| **P0** | [2.3](#item-2-3) | ✅ [已完成](#landed-2-3) | Preview 签名密钥持久化（防重启全量失效） | Silo 代码自审 |
| **P0** | [2.4](#item-2-4) | ✅ [已完成](#landed-2-4) | 出网审计日志保留/清理策略（防写满磁盘致 503） | Silo 代码自审 |
| **P0** | [2.5](#item-2-5) | 🟡 [部分完成](#landed-2-5) | Cloud Hypervisor 快照复用校验、页缓存优化与上游跟进（不依赖第三方 fork，保留自研/自管 vendor 补丁选项） | Silo 代码自审 / 上游 CH / E2B |
| **P0** | [2.34](#item-2-34) | ✅ [已完成](#landed-2-34) | 幂等键在 `Uncertain` 结果下防误删与结构化 `Should-Retry` 重试契约 | Silo 代码自审 / E2B |
| **P1** | [2.6](#item-2-6) | ✅ [已完成](#landed-2-6) | 批量 `Fork`（1–32 分支）并发启动与激活 | Silo 代码自审 |
| **P1** | [2.7](#item-2-7) | ✅ [已完成](#landed-2-7) | 快照 TTL 自动回收（Published Checkpoint 过期治理） | CubeSandbox / Silo 代码自审 |
| **P1** | [2.8](#item-2-8) | 未开始 | 网络与磁盘 QoS 精细化（`virtio-net` / 按规格与租户 / proxy 限速 / 在途捕获真实磁盘 Headroom 预留） | CubeSandbox & Microsandbox & E2B |
| **P1** | [2.10](#item-2-10) | ✅ [已完成](#landed-2-10) | `quarantined` 隔离对象管理面处置闭环（防宿主配额泄漏） | Silo 代码自审 |
| **P1** | [2.11](#item-2-11) | 未开始 | 网关穿透与预览增强（Workload WebSocket、Preview 子域名、`maskRequestHost`、1s 退役宽限与 Loopback 控制） | Silo 代码自审 / CubeSandbox & Microsandbox & E2B |
| **P1** | [2.12](#item-2-12) | 未开始 | Egress 协议能力补齐（MITM HTTP/2 & WebSocket 验真、QUIC 防绕过、DNS 纵深与 Direct 热更新 RST / UDP 即时收敛） | Silo 代码自审 / Microsandbox & CubeSandbox & E2B |
| **P1** | [2.24](#item-2-24) | 🟡 [部分完成](#landed-2-24) | 恢复/分叉前的工作负载冻结屏障（Workload Freeze/Thaw、Spawn Barrier、`Held /init`）与后恢复一致性补丁 | Microsandbox & CubeSandbox & E2B |
| **P1** | [2.25](#item-2-25) | 未开始 | Workload 多路复用按 Exec 信用流控与 Stalled-Guest 接纳闸门 | Microsandbox |
| **P1** | [2.26](#item-2-26) | 未开始 | 凭据防外泄深度加固（编码变体检测、`BlockAndTerminate`、zeroize）与 Agent 友好拒绝响应 | Microsandbox |
| **P1** | [2.35](#item-2-35) | 未开始 | 流量自动唤醒（Auto-Resume）Singleflight 脱离首请求取消与有界等待队列 | Silo 代码自审 / E2B |
| **P1** | [2.36](#item-2-36) | 未开始 | 快照前 Guest Agent 探活与“失联客体”分级策略（`guest_unresponsive` + 冷启救援） | E2B |
| **P2** | [2.9](#item-2-9) | 未开始 | Warm Pool 在线动态调参与并发补池 | CocoonStack |
| **P2** | [2.13](#item-2-13) | 未开始 | OCI 镜像导入能力扩展（`zstd`、单设备拼接突破 16 层、内置 Registry Pull、按层锁并发导入） | Silo 代码自审 / Microsandbox |
| **P2** | [2.14](#item-2-14) | 未开始 | 受管独立持久化数据卷（Owned/Named/单文件卷、生命周期防串租户、异步句柄回收与 `openat2`/`xattr` 隔离） | CubeSandbox & CocoonStack & Microsandbox & E2B |
| **P2** | [2.15](#item-2-15) | 未开始 | 内存回收（`virtio-balloon` + `damon_reclaim`）与可写盘空间回收（DISCARD / `fstrim`） | Silo 代码自审 / CocoonStack & CubeSandbox |
| **P2** | [2.16](#item-2-16) | 未开始 | 可观测性（双视角 `/metrics` + Epoch、路由模板脱敏、Delta 导出）、有界控制台日志与 SSRF 安全 Webhook | CubeSandbox & CocoonStack & Microsandbox & E2B |
| **P2** | [2.17](#item-2-17) | 未开始 | 安全运维治理（Token/TLS 热轮换、读写分离 + Shadow 限流、只读角色脱敏、SQLite 维护与分批安全清理） | Silo 代码自审 / CubeSandbox & E2B |
| **P2** | [2.18](#item-2-18) | 未开始 | 快照冷归档（Archive）、增量 `--since` 归档包、优先级迁移流控与跨机导入导出（含用户态 NBD 留底评估） | CocoonStack & Microsandbox & E2B |
| **P2** | [2.19](#item-2-19) | 未开始 | 单模板动态规格扩缩容（低优先 / 有条件，含 Threaded `vcpu` cgroup、IRQ 迁移与 Resume 期内存缩容） | CubeSandbox & Microsandbox & E2B |
| **P2** | [2.27](#item-2-27) | 未开始 | 生命周期语义增强：持续活跃保活、`idle_timeout`/`max_duration` 拆分、`Draining` 态与 `paused` 配额释放 | CubeSandbox & Microsandbox |
| **P2** | [2.28](#item-2-28) | 未开始 | 组件能力声明、冻结前非破坏性预检与变更 Dry-Run 规划器 | CubeSandbox & Microsandbox |
| **P2** | [2.29](#item-2-29) | 未开始 | 结构化崩溃归因、无特权 Jail 脏盘日志重放、客体复位/关机语义、主动健康探针与模板钩子 | CubeSandbox & E2B |
| **P2** | [2.30](#item-2-30) | 未开始 | Sandbox 元数据过滤分页与 Checkpoint/模板稳定别名（Aliases） | CubeSandbox |
| **P2** | [2.31](#item-2-31) | 未开始 | 在线 Root Disk 扩容、宿主全局写回预算与 NUMA 拓扑放置/预热池 | Microsandbox & CubeSandbox |
| **P2** | [2.37](#item-2-37) | 未开始 | 客体 Agent 零停机升级路径（同 PID `execve` 热交接 & 离线无挂载替换） | E2B |
| **P2** | [2.38](#item-2-38) | 未开始 | 声明式工作负载身份（Workload Identity / 短时 JWT-SVID，免静态密钥落盘） | E2B |
| **P3** | [2.20](#item-2-20) | 未开始 | Guest 轻量无 `systemd` 直启模式（`agent` PID 1 + 可选 handoff）与进程/会话边界加固 | Silo 代码自审 / Microsandbox |
| **P3** | [2.21](#item-2-21) | 未开始 | Guest Workload 协议增量原语（`tree_*`、`fs_watch`、原始块通道、分片合并、detach stdin、宿主终结 SSH/SFTP） | CocoonStack & CubeSandbox & Microsandbox |
| **P3** | [2.22](#item-2-22) | 未开始 | 多语言 SDK（共享无语言协议包与跨语言 golden fixtures）、MCP Server 与外围薄 E2B 兼容层 | CocoonStack & CubeSandbox & Microsandbox |
| **P3** | [2.23](#item-2-23) | 未开始 | 未来多节点扩展路径（`memberlist` Mesh / K8s L3 APIService） | CocoonStack |
| **P3** | [2.32](#item-2-32) | 未开始 | 客体纵深防御：受限安全档（`Restricted`）与基线/按 Exec `RLIMIT`s | Microsandbox |
| **P3** | [2.33](#item-2-33) | 未开始 | FS-only 快照（`FIFREEZE`/`FITHAW`，低优先 / 有条件） | CubeSandbox & Microsandbox |

---

## 3. 详细条目与 Workaround 说明

### P0：确定性缺陷、线上故障隐患与热路径性能

<a id="item-2-1"></a>
#### 2.1 克隆热路径重复全量 SHA-256 扫描
- **现状定位**：[internal/sandbox/vm.go](internal/sandbox/vm.go#L216-L247) 与 [internal/host/storage/restore_linux.go](internal/host/storage/restore_linux.go#L63-L105)（以及 `prepare` / `PublishFile` / `SyncMaterials`，见 [restore_linux.go](internal/host/storage/restore_linux.go#L208-L291)）。
- **当前影响 / Workaround**：每次 `startClonedVM` 都会对 `config.json`、`state.json`、`disk.raw`、`memory-ranges` 重复执行多轮全量 SHA-256 校验（`VerifyRestoreSourceFiles` → `PrepareClone` → `PublishFile` → `SyncMaterials`）。这会把本应十余毫秒的 hardlink + reflink 克隆拖慢至数百毫秒乃至秒级，同时强制把整块 `memory-ranges` 灌入宿主机页缓存，削弱按需缺页与高密度共享优势。
  - *临时约束*：当前依赖 Warm Pool 掩盖在线克隆延迟。
- **强化方案**（结合 `AGENTS.md` 受控私有状态目录原则）：
  - 快照封存发布后在受控目录内只读不可变，克隆热路径改为校验目录与文件 inode 身份 `(dev, ino, size, mtime)`，移除热路径上的重复全量内容哈希；
  - 将全量 SHA-256 保留在**快照封存发布、外部导入、`siloctl admin doctor` 与离线巡检**阶段。

<a id="item-2-2"></a>
#### 2.2 出网 MITM 的 PKI 持久化与重启接管连续性（真实缺陷）
- **现状定位**：[internal/egress/manager.go](internal/egress/manager.go#L163) 在 `egress.New()` 时调用 `newCA()` 仅在内存中生成临时 CA；[protocol/README.md](protocol/README.md#L77) 仅通过 `SSL_CERT_FILE` 等环境变量向 guest 注入 `/run/sandbox-ca.pem`。
- **当前影响 / Workaround**：
  1. Silo daemon 重启并接管存活的 `proxy` 模式 VM 后，新进程签发的 MITM leaf 证书与 guest 内原有 `/run/sandbox-ca.pem`（及已启动长驻进程的 CA pool）不匹配，导致存量 VM 的 HTTPS 出网断链失败；
  2. 忽略 `SSL_CERT_FILE` 等环境变量的二进制/运行时无法透明工作。
  - *临时约束*：当前重启 daemon 后需要重建或重新激活 `proxy` 模式 sandbox 才能恢复 HTTPS MITM。
- **强化方案**（参考 CocoonStack）：
  - 引入**持久化 Root CA + 节点级 Intermediate CA**，私钥仅存放在节点私有 `credentials/` 目录下（遵循 `AGENTS.md`：绝不入 SQLite、离线备份或 guest）；
  - Root 证书支持预埋入基础镜像系统信任库，实现 daemon 重启不断链，同时允许 Intermediate CA 按需轮换而不影响存量快照与存活 VM。

<a id="item-2-3"></a>
#### 2.3 Preview 签名密钥非持久化（重启后全量失效）
- **现状定位**：[internal/dataplane/service.go](internal/dataplane/service.go#L64-L66) 与 [service.go](internal/dataplane/service.go#L85-L101) 在进程启动时通过 `newProcessKey()` 生成随机内存密钥。
- **当前影响 / Workaround**：即使 daemon 重启后无缝接管存活 VM，所有已签发且仍在 lease 有效期内的 Preview URL 都会立刻返回 404。
  - *临时约束*：重启 daemon 后上层业务必须重新调用 `POST /v1/sandboxes/:id/preview` 签发新链接。
- **强化方案**：将 `previewKey` 持久化到节点私有 `credentials/`（同属节点私有秘密，不入 SQLite 与离线备份），支持主/备双密钥窗口以实现无感轮换。

<a id="item-2-4"></a>
#### 2.4 出网审计日志只轮转、不清理（磁盘写满致全线 503）
- **现状定位**：[internal/dataplane/audit.go](internal/dataplane/audit.go#L169-L196)。
- **当前影响 / Workaround**：`AuditLog` 达到 `maxBytes` 后会归档为只读 `0400` 的 `audit-000000000000000N.jsonl`，但代码中没有任何归档份数上限、保留时间或 GC 回收逻辑。长期高吞吐运行会静默打满磁盘；由于 `AuditRecord` 是 fail-closed 的，落盘失败将直接导致所有带凭据出网请求全部返回 503。
  - *临时约束*：当前必须依赖宿主机外部运维脚本/cron 手动采集并清理历史归档文件。
- **强化方案**：增加可配置的最大归档份数 / 最大总占用字节数策略，或提供受控的管理面归档回收/对接外部日志采集后的确认清理机制。

<a id="item-2-5"></a>
#### 2.5 Cloud Hypervisor 快照复用校验、页缓存优化与上游跟进（不依赖第三方 fork，保留自管 vendor 选项）
- **现状定位**：[deploy/host/cloud-hypervisor-version](deploy/host/cloud-hypervisor-version)、[deploy/host/cloud-hypervisor-revision](deploy/host/cloud-hypervisor-revision)、[deploy/host/cloud-hypervisor-sha256](deploy/host/cloud-hypervisor-sha256)、[deploy/host/fetch-cloud-hypervisor.sh](deploy/host/fetch-cloud-hypervisor.sh) 与 [internal/host/ch/cloudhypervisor_linux.go](internal/host/ch/cloudhypervisor_linux.go#L25-L29) 当前直接锁定**上游 `cloud-hypervisor/cloud-hypervisor`** 的 `v55.0` 官方静态 release（`96bd3afd6d`）；[internal/sandbox/capture.go](internal/sandbox/capture.go#L190) 在暂停窗口外对产物执行 `storage.HashTree` 全量校验。
- **架构约束**：**不采用 CocoonStack 或 CubeSandbox 的第三方 CH fork**，避免绑定外部 fork 的发版节奏与供应链风险；默认优先跟进上游 `cloud-hypervisor` 主线，**但不排除未来由 Silo 自行 vendor 上游源码并维护极小、自控的补丁集**（若关键收益项上游合入过慢，按独立 patch 队列 + build receipt + compatibility ID 自主管控）。
- **两家 CH Fork 实际新增内容速览（明确不切 fork 时有意延后/观察上游合入的能力清单）**：
  - **CocoonStack CH Fork**（基于上游主线打的 9 个轻量精准补丁，部分已提交上游 PR）：
    1. **COW 恢复去掉 `MADV_HUGEPAGE`**（`b70cb1515`）：避免大 folio（~4 MiB）预读放大，16 路并发克隆恢复 p50 由 47.8 ms 降至 8.9 ms（随机读多负载约慢 3.5%）；
    2. **COW 再快照保留页缓存共享**（`d5acf6684`，上游 PR #9115）：引入 `guest_memory_delta`，使 COW 恢复 VM 再捕获/再恢复后仍共享底层页缓存；
    3. **KVM dirty logging `diff` 增量快照序列**（`f9080ab58`、`6f4ca3ba8`、`a550676a0`）：支持连续序列增量导出与 `vm.end-snapshot-series`，并拒绝无法观测设备写入的场景；
    4. **`virtio-balloon` 释放页匿名重映射**（`0b17a447d`）：将 balloon 归还的 COW 文件页重映射为 `MADV_NOHUGEPAGE` 匿名页，防写复用按 2 MiB 膨胀；
    5. **稳定性与跨机兼容**：`io_uring` `-EAGAIN` 重试（`e1a1f5fed`）、CPUID `0x8000_0021.EAX` 忽略 `VERW_CLEAR` 以支持同型号不同微码版本跨机恢复（`01b35b674`）、允许 Guest OS 分配 PCI BAR 地址（`269588a20`，上游 PR #9529）。
  - **CubeSandbox CH Fork（`CubeHypervisor`，深度内嵌改造）**：
    1. **无 KVM dirty-log 内存快照引擎**：`SparseFull`（`2b7d3131`，`pagemap` + `SEEK_DATA` 跳过未映射页与 `≥64 KiB` 零块）、`PagemapAnon`（`d6d664e3`/`23d31267`，仅凭 `pagemap` `!PM_FILE` 判 COW 私有脏页，免 `CAP_SYS_ADMIN`、零运行期缺页开销、适配 ARM64 真实页大小）、`SoftDirty` 周期增量与自动降级（`62e0d56d`/`99c45658`），以及将旧 VM 清理移出 `pause` 关键路径（`4b9c5809`）；
    2. **原生 `virtiofs` / `host-mount` 集成**：支持 host-mount 快照克隆（`b94139f1`）、预序列化加速（`2bd6e808`）、安全加固（`3b063e75`/`a34f0bcf`）与运行时 `virtiofs` 热插拔（`acd8f3bf`）；
    3. **设备/恢复稳定性与 I/O 优化**：`virtio-balloon` `free_page_reporting`（`29193d10`）、`virtio-vsock` `EVENT_IDX`（`0fa21a74`）与恢复期旧 vsock 流 RST（`6f722953`）、`virtio-blk` 暂停期排空刷盘（`36432596`）与 `SEG_MAX`/`INDIRECT_DESC`（`593f84bf`）、`guest_reset_shutdown` 防 guest 复位挂死 shim（`6efef129`）、TAP TX `EIO` 丢帧不杀 VM（`3293bead`）、容忍被拒 MSR（`f83d9e66`）及 ARM64 跳过零值恢复 ioctl（`89a9c812`）；
    4. **私有云耦合改造**：OpenCloudOS PVM 定制内核支持、`ivshmem`、Rust 进程内库链接封装（供 `CubeShim` 调用）。
- **当前影响 / Workaround**：
  1. 上游 `v55.0`（`96bd3afd6d`）对 `CopyOnWrite` 恢复后的 VM 在同文件系统（XFS/btrfs）再捕获已自带 reflink + pagemap 脏页复用，但冷启动 VM 首次捕获或非 reflink 文件系统仍为全量写出，且当前缺少运行时观测确认 reflink 确实命中而未静默退化；
  2. 封存阶段的 `storage.HashTree`（[internal/sandbox/capture.go](internal/sandbox/capture.go#L190)）会顺序读取整块 `memory-ranges`，在高密度高频 `pause`/`checkpoint` 场景下会冲刷宿主机页缓存；
  3. COW 取消 `MADV_HUGEPAGE`、原生 `diff` 增量快照序列、`SparseFull` 等优化需等上游主线正式合入后方可升级消费。
- **强化方案**（上游 CH 优先 + Silo 宿主侧优化 + 按需自管 vendor）：
  - **上游优先 + 按需最小自管 vendor**：优先跟踪 `cloud-hypervisor/cloud-hypervisor` 正式合入的快照与 I/O 优化；若某项高收益改动（如取消 COW `MADV_HUGEPAGE`、`SparseFull`/`PagemapAnon`、`io_uring` `-EAGAIN` 重试、`guest_reset_shutdown`）在上游合入滞后且成为 Silo 实测瓶颈，可由 Silo 自行 vendor 上游源码并施加可审计的最小补丁集，同步更新 build receipt 与 compatibility ID；
  - **吃满并可观测上游已有 COW + Reflink 复用**：在部署校验与 `silo --mode doctor` / 捕获指标中核验 `vms/` 与 `snapshots/` 同处支持 reflink（XFS/btrfs）的文件系统，观测捕获后实际独占块占比，避免静默退化为全量拷贝；
  - **宿主侧捕获期页缓存优化**：对封存期全量 `HashTree` 评估稀疏区间感知或校验后通过 `posix_fadvise(POSIX_FADV_DONTNEED)` 释放冷快照页缓存，降低高频捕获对宿主机页缓存的挤压；配合 **[2.24](#item-2-24)** 做好捕获顺序与冻结/解冻屏障，继续保留现有 `/proc/PID/maps` COW 核验不变量；
  - **按需跟踪上游 `ondemand`（userfaultfd）与 `offload_daemon`**：供远期 **[2.18](#item-2-18)** 冷归档/远程唤醒评估（当前上游限制 `shared=on` 且不支持 `net_fds`，暂不替代本地 `CopyOnWrite` 主路径）；若未来引入 UFFD 懒加载或 4 KiB 增量内存 diff，借鉴 E2B 的 **Prefetch Harvest**（pause/checkpoint 后用完全断网 + `thaw=skip` 的一次性 throwaway VM 采集“恢复到 agent 就绪”热页序列）、**防碎片去重预算**（限制单块最大回源窗口数，防深度 diff 链读放大）与 pause 前客体 agent 匿名堆 **`MADV_COLLAPSE`** 折叠。

<a id="item-2-34"></a>
#### 2.34 幂等键在 `Uncertain` 结果下防误删与结构化 `Should-Retry` 重试契约（真实缺陷）
- **现状定位**：[internal/sandbox/idempotency.go](internal/sandbox/idempotency.go#L103-L115) 在 `work()` 返回任意非 `nil` 错误时无条件删除 `idempotency_keys` 记录；[internal/api/error.go](internal/api/error.go#L35-L44) 与 [internal/api/error.go](internal/api/error.go#L115-L119) 将 `errs.IsUncertain` 与 `errs.IsTemporary` 统一映射为完全相同的 `503 CodeUnknown`，且不输出重试提示头。
- **当前影响 / Workaround**：
  1. 当创建/暂停/分叉等写操作因超时、断连或底层结果未知返回 `Uncertain` 时（此时副作用可能已提交或仍在后台推进），立即删除幂等键会导致客户端携带同一 `Idempotency-Key` 重试时穿透防重，可能重复创建沙箱或重复扣配额；
  2. 上层调用方与 SDK 收到 `503 CodeUnknown` 时无法分辨“确定零副作用可立即重试”与“结果未知禁止盲目重试”。
  - *临时约束*：当前客户端遇到 `503 CodeUnknown` 必须先查询列表/资源状态确认是否已生效，不能依赖同 `Idempotency-Key` 盲目重试。
- **强化方案**（参考 E2B `idempotency/executor` & `httperror`）：
  - **幂等状态机分级**：将 `idempotency_keys` 状态细分为 `in_flight`（`409`, `Should-Retry: true`）、`retryable`（仅当明确判定零副作用失败时允许同键重入）、`completed`（重放缓存响应）与 **`outcome_unknown`**（遇 `Uncertain`/panic/超预期完成时间时**保留占位绝不删键**，返 `422` + `Should-Retry: false`）；
  - **统一三态 `Retryability` 响应头**：在 `translateError` 区分确定可重试（`CanRetry` → `Should-Retry: true`，按需配 `Retry-After`）、不可重试（`NoRetry` → `Should-Retry: false`）与未分类（`UndefinedRetry` 不写头），并在 panic 恢复路径清除已写入的重试头；
  - **隐式默认值指纹**：对由租户/节点默认配置补齐的关键请求字段（如未来默认入站/端口策略）纳入请求指纹，避免默认配置变更后同键重放产出与首次语义不同的沙箱。

---

### P1：生命周期、并发吞吐、资源 QoS 与运维闭环

<a id="item-2-6"></a>
#### 2.6 批量 `Fork`（1–32 分支）完全串行启动与激活
- **现状定位**：[internal/sandbox/fork.go](internal/sandbox/fork.go#L215-L244)。
- **当前影响 / Workaround**：DB 配额与资源行已在前序单事务中一次性原子预留，但随后 `startClonedVM` → `activateVM` → `persistVMRunning` → `UpdateSandboxRunning` 在单 `for` 循环内逐个串行执行。AI Agent 树搜索/并行评测一次 fork 16–32 个分支时，延迟线性放大。
- **强化方案**：改为有界并发 worker 池（如 4–8 并发度），配合 `errgroup` + context cancellation，任一分支失败立即中止其余分支并执行现有 `rollbackBatch`。

<a id="item-2-7"></a>
#### 2.7 快照 TTL 自动回收（Published Checkpoint 过期治理）
- **现状定位**：[internal/migration/000000_baseline.up.sql](internal/migration/000000_baseline.up.sql#L27-L40) 的 `snapshots` 表无过期字段；running 与 paused 沙箱均有租约兜底，但 published checkpoint 目前永不过期，仅靠人工取消发布或无引用 GC 清理。
- **当前影响 / Workaround**：实验性或自动化评测/Agent 流程产出的 checkpoint 一旦调用方异常退出未及时删除，会永久占压租户 `MaxStorageMiB` 配额与宿主机磁盘。
- **强化方案**（原 2.7 拆出保留项）：
  - 为 `snapshots` 表增加可选 `expires_at`（`Checkpoint` / `Build` 接受可选 `ttl_seconds`，0 表示不过期），在 `Catalog` 列表/查询与 `loadPublishedSnapshot` 读路径即时过滤已过期快照，消除过期后到 GC 扫描前被新请求领取的竞态窗口；
  - 复用 [internal/gc](internal/gc) 与 `SnapshotPins` / `CountSandboxesUsingSnapshot` 引用保护自动回收：到期且无活跃引用时直接标 `deleting` 并清理文件，仍有引用（如 `paused` 沙箱或热克隆 pin）时先降级 `published=0`，待引用归零后自动回收；`MaintainWarmPool` 同步淘汰已过期快照对应的 warm VM。

<a id="item-2-8"></a>
#### 2.8 网络与磁盘 QoS 精细化（防多租户 Noisy Neighbor）
- **现状定位**：[internal/host/ch/disks.go](internal/host/ch/disks.go#L14-L43) 已有 `virtio-blk` 令牌桶，但仅支持 daemon 级默认值；[internal/host/ch/client.go](internal/host/ch/client.go#L104-L112) 的 `netConfig` 尚未接入 CH 的 `rate_limiter_config`；`egress` proxy 目前主要限制并发连接数，缺少带宽/吞吐限流。
- **强化方案**（参考 CubeSandbox、Microsandbox & E2B `pause_disk_admission`）：
  - 在 `netConfig` 补充 `rate_limiter_config`（带宽 + PPS 令牌桶）；
  - 将磁盘与网络 QoS 配置提升到 `Shape` 或租户配额策略中，支持按规格/租户差异化限流；
  - 为 `egress` proxy 增加每 sandbox / 每租户吞吐限速、较深 TCP accept 队列（如 `1024` 应对反向代理突发）以及连接/会话准入拒绝计数指标（`inbound_tcp.rejected` / `outbound_tcp.rejected`），并配合 **[2.31](#item-2-31)** 的宿主全局写回预算避免多 VM 挤爆页缓存；
  - **在途捕获两阶段磁盘 Headroom 预留**：在 `pause`/`checkpoint` 进入破坏性写盘前，除现有 DB `HostUsage` 配额外，基于真实文件系统 `statfs.Bavail` 叠加在途捕获预留与安全余量（headroom）执行原子准入检查（防多路并发捕获或外部写盘瞬间写爆宿主机磁盘），落盘完成后缩减预留、归档/清理后全额释放。

<a id="item-2-10"></a>
#### 2.10 `quarantined` 隔离对象缺少管理面处置闭环（宿主配额泄漏风险）
- **现状定位**：[internal/sandbox/reconcile.go](internal/sandbox/reconcile.go#L76-L145)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go#L602-L637)、[internal/api/management.go](internal/api/management.go)。
- **当前影响 / Workaround**：管理 UDS 目前仅有 `import` 和 `gc` 两个动作，没有查看/清理 `quarantined` 对象的能力；且若某 sandbox 绑定的 `vms` 行损坏导致 `loadVM` 失败，`Release` 会把 sandbox 标 `terminated`，但损坏的 `quarantined` VM 行不会被标 `deleting`，其 `host_bytes`/`host_memory_mib`/`host_vcpus` 会永久占压宿主预算。
  - *临时约束*：出现隔离对象后需人工排查宿主机并直接介入 SQLite 清理。
- **强化方案**：在管理 UDS 与 `siloctl admin` 中补齐 `quarantine list / inspect / purge` 命令；`purge` 在核验宿主 VMM 进程已死或显式强制确认后，安全回收目录与 DB 行并释放宿主容量。

<a id="item-2-11"></a>
#### 2.11 传输协议与网关穿透：Workload WebSocket 封装 & Preview 子域名模式
- **现状定位**：[internal/api/data.go](internal/api/data.go#L37-L50)（`connectSandbox`）与 [internal/api/data.go](internal/api/data.go#L166-L237)（`preview`）。
- **当前影响 / Workaround**：
  1. `GET /v1/sandboxes/:id/connect` 强制 `r.ProtoMajor == 1` + 自定义 `Upgrade: sandbox-v1` + `Hijack`，穿过标准 L7 反向代理（Nginx/Envoy/ALB/Cloudflare HTTP/2）时容易被拦截；
  2. Preview 仅支持路径前缀 `/preview/<cap>/`，且硬编码剥离 `Cookie`/`Set-Cookie`/`Authorization` 并设 `ResponseHeaderTimeout: 30s`，缺少上游 `Host` 重写，导致 Vite/Next.js/Django（根绝对路径 `/assets/...` 与 `Host` 白名单校验）、Jupyter/code-server（依赖 Cookie/WebSocket）和 SSE 应用难以正常预览。
  - *临时约束*：当前 `connect` 需直连 Silo 或专用 TCP/HTTP1.1 透传入口；Preview 仅适用于无状态、支持相对路径且不校验 `Host` 的简单 HTTP 服务。
- **强化方案**（参考 CubeSandbox & Microsandbox）：
  - 为 `sandbox-v1` 增加薄 **WebSocket binary 传输封装**（保留原 raw upgrade）；
  - Preview 支持可选的**独立子域名 Host 路由模式**（`<cap>.preview.example.com`）与可配置的 WebSocket/SSE/Cookie 透传策略；
  - 支持 **`maskRequestHost`**（如路由后重写上游 `Host: localhost:${PORT}` 并附带 `X-Forwarded-Host`），解决开发服务器 `Host` 白名单拒绝问题；
  - 建立反向代理头/Cookie 安全不变量：保留 `silo-*`/`x-silo-*` 头与 `__Host-silo_*` Cookie 双向剥离、覆写 `X-Forwarded-*`、剥离 guest 伪造的代理错误头（保证代理 404/429/502/503/504 语义无歧义），并可选支持 per-sandbox 固定入站访问 token（同时覆盖 HTTP/gRPC，不入日志且跨 pause/resume 保持不变）；
  - **单生命周期代理所有权、1s 退役宽限与 Loopback 显式开关**（参考 E2B `proxy/pool/owner` & `exposeLocalhostPorts`）：按 sandbox 生命周期追踪活跃代理处理器与拨号连接，沙箱停止/重绑时先封闭接纳并对退役流仅给 `1s` 终态写宽限即切断（防止慢前端阻塞网络槽位/资源回收），槽位释放失败时标为 retained 拒绝复用；为 `port_forward` / Preview 增加显式 `expose_localhost_ports` 控制开关，允许按策略禁止暴露仅监听 `127.0.0.1` 的 guest 内部服务。

<a id="item-2-12"></a>
#### 2.12 Egress 协议能力补齐（MITM HTTP/2 & WebSocket / DNS 纵深 / Direct 热更新与 IPv6）
- **现状定位**：[internal/egress/README.md](internal/egress/README.md#L67-L80)、[docs/network-policy.md](docs/network-policy.md#L13-L17)。
- **当前影响 / Workaround**：
  1. `proxy` 模式 MITM 仅支持 HTTP/1.1 且强制拒绝 HTTP Upgrade（WebSocket）与 HTTP/2 / gRPC，导致 Agent 无法连 Realtime WebSocket API 或 gRPC 上游；
  2. `proxy` 模式完全禁用上游 keepalive 连接池，每次请求重做 DNS + TCP + TLS 握手，高频调用延迟偏高；绑定 secret 时彻底禁用 SOCKS5 且强制 `Accept-Encoding: identity` 拒绝压缩响应；
  3. `direct` 模式仅支持 IPv4 静态 CIDR（最多 256 条），无端口/协议粒度、无管理员级 `AllowPrivateCIDRs` 豁免出口，策略变更时也缺少对失效存量连接的快速终止。
- **强化方案**（参考 Microsandbox & CubeSandbox，坚持 fail-closed 原则）：
  - **MITM 协议扩展与防绕过**：
    - 支持 **HTTP/2 HPACK 有状态 MITM**（限制单头块 64 KiB / 并发 1024 流）与 **WebSocket `101` 验真升级**（严格校验请求 `Upgrade: websocket` 及上游 `Sec-WebSocket-Accept` SHA-1，防止恶意上游在未协商时强回 `101` 逃逸后续 L7 检查）；
    - **QUIC / HTTP3 防绕过**：对受 L7 管控的目标强制拦截 UDP/443（`block_quic_on_intercept`），迫使客户端回退 TCP 进入 MITM 代理；
    - 支持按 host 隔离 SOCKS5 与带凭据 HTTP 规则、按 host 隔离的自定义上游 CA（`ScopedUpstreamCaCert`）、可配置 NAT64 `/96` 前缀、平台级不可放宽底线策略（租户规则只能收窄）以及可选流式解压脱敏。
  - **DNS 纵深防护**：拦截私网反向解析（`in-addr.arpa`/`ip6.arpa`）及 `.local`/mDNS（5353）/LLMNR（5355）/NetBIOS-NS（137）/DoQ；校验 DNS 全部分区（含 Authority/Additional/CNAME/SVCB/HTTPS/DNAME）；策略拒绝返回 `NXDOMAIN`（避免 stub resolver 重试卡顿），绑定表耗尽返回 `SERVFAIL`，并在 TLS SNI 阶段对过期 DNS 绑定做重验。
  - **`direct` 模式强化**（补充参考 E2B `network/firewall` & `tcpfirewall`）：支持 `port+proto` 粒度放行（且无端口 `deny` 覆盖全端口，防窄 `allow` 绕过宽 `deny`）、管理员可控私有 CIDR 豁免、IPv6 双栈、交由宿主路由表选路（兼容多网卡/VPN/WireGuard），以及策略热更新递增 `policy_version` 对不再放行的存量流清 conntrack 并回送 **TCP RST** 快速失败（替代静默黑洞超时）；同时对 **guest 发起的 UDP 不走 `ESTABLISHED` 放行**（让收紧策略对长寿命 UDP 流逐包即时生效），宿主机共享过滤表采用 O(1) `ifname`/`interval` 集合保持规则数恒定，按端口分流 HTTP/TLS 与其他协议防止 SSH 等 server-first 协议被 SNI 嗅探阻塞。

<a id="item-2-24"></a>
#### 2.24 恢复/分叉前的工作负载冻结屏障（Workload Freeze/Thaw）与后恢复一致性补丁
- **现状定位**：[internal/sandbox/capture.go](internal/sandbox/capture.go#L143-L179)、[guest/README.md](guest/README.md#L57)、[guest/agent/src/system.rs](guest/agent/src/system.rs#L14-L71)、[guest/agent/src/system.rs](guest/agent/src/system.rs#L165-L181)、[internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L154-L196)。
- **当前影响 / Workaround**：
  1. 当前捕获仅暂停 CH，恢复 `Unpause` 后客体内核与已有业务进程会同时恢复调度，早于 Control `2046` 的 `reseed`/`clock_sync`/`activate` 完成——在 `resume`/`fork` 瞬间，存量租户进程可能读到旧内核熵池、过期时钟或旧主机名；
  2. `activate(reset_identity=true)` 更新了 `sethostname`、`/etc/machine-id` 和 `/etc/hostname`，但**未刷新 `/etc/hosts`**，导致客体内解析新 hostname 失败；
  3. 仅在启动/恢复瞬间做一次 `clock_sync`，长驻 VM 缺少持续时钟漂移补偿；VMM 配置尚未显式约束异常 guest 触发的复位行为。
  - *临时约束*：当前 golden 模板依赖 `prepare_template` 尽量保持无活跃业务请求，但带运行中后台进程的 `pause`/`fork` 仍存在恢复竞态窗口。
- **强化方案**（参考 Microsandbox `WorkloadLatch`、CubeSandbox & E2B `cgroups/spawn`、`envd_held_init`）：
  - 在 guest 内将所有业务进程纳入独立 cgroup v2 子树（在 fork-to-exec 异步信号安全窗口经预打开 `cgroup.procs` FD 写入），捕获前执行带单调 `freeze_gen` 代次的 cgroup freezer 冻结并排空输出截点：
    - **Spawn Barrier 防死锁**：冻结前用加权信号量（`SpawnBarrier`）排空在途 fork/exec 并在冻结窗口内直接返回可重试错误；spawn 前探测祖先链 `cgroup.events`，避免对已冻结或 guest 自冻 cgroup（如沙箱内 `docker pause`）调用 `CLONE_INTO_CGROUP` 导致 `sandbox-agent` 线程死锁；
    - **层级冻结与安全解冻**：优先冻结已知静态业务 cgroup（防恶意 guest 创建大量子 cgroup 挤出扫描上限），保留 guest 自行冻结的 cgroup 不越权解冻，并设置 guest 单调时钟看门狗（如 `10m`）防止孤儿永久冻结；
  - 恢复/分叉时先仅放开客体内核运行（业务 cgroup 维持冻结），待 **VM Generation ID（`add_vmfork_randomness`）确认处理 + `reseed` + 漂移校偏 + `activate`（含就地 truncate+write 刷新 `/etc/hosts` 保留 inode）** 全部完成后，核对 `freeze_gen` 代次一致再解冻业务 cgroup 并放行网络；
  - **延迟现算时间戳与异步 Re-Init 截断**：借鉴 E2B 的 `Held /init`（客体 handler 受理后再现算时间戳并扣减处理延迟，消除队列抖动与盲目重试风暴），以及若未来引入 post-checkpoint 后台异步 `re-init`，必须在下一次 `pause` 冻结前设立截断屏障，防止延迟到达的旧 `re-init` 意外解冻新一轮快照；
  - 在 `sandbox-agent` 增加每 30s 采样 `/dev/ptp0`（`PTP_SYS_OFFSET`）做单次 ≤3ms 平滑校偏的后台任务，并在 CH 升级时评估开启 `guest_reset_shutdown` 防止异常 guest 复位导致 VMM 失控。

<a id="item-2-25"></a>
#### 2.25 Workload 多路复用按 Exec 信用流控与 Stalled-Guest 接纳闸门
- **现状定位**：[protocol/README.md](protocol/README.md#L35-L37)（每连接 16 并发 RPC、8 帧出站队列、8 块入站队列、30s 输出停滞与 60s 输入空闲直接断连）。
- **当前影响 / Workaround**：多路复用同一条 Workload `2048` 连接时，单条不及时读取 stdout/stderr 或阻塞 stdin 的慢 exec 容易触发连接级队头阻塞或直接连带终止同连接上其他健康 RPC；同时宿主缺少按 exec 维度的端到端缓冲字节记账。
- **强化方案**（参考 Microsandbox `EXEC_IO_SPEC`）：
  - 引入**按 exec 粒度的端到端字节信用流控**（例如 stdin 64 KiB、stdout+stderr 合并 1 MiB 信用窗口），配合合并累计 ACK（`ExecStdinAck`/`ExecOutputAck`，每方向至多 1 条在途），且已退出进程在其保留输出被消费/关闭前继续持有槽位记账，防宿主与 agent 内存膨胀；
  - 在共享通道上拆分**独立有界控制队列**，保证 `cancel`/信号/流控 ACK 在数据洪峰下仍能前进；
  - 增加 **Stalled-Guest 接纳闸门**：当 guest 侧输入通道持续阻塞超过阈值（剔除 paused 时段）时，拒绝新客户端接入而不粗暴杀死存量会话，待阻塞排空后恢复。

<a id="item-2-26"></a>
#### 2.26 凭据防外泄深度加固与 Agent 友好拒绝响应
- **现状定位**：[internal/egress/secrets.go](internal/egress/secrets.go#L95-L120)、[internal/egress/README.md](internal/egress/README.md#L72-L80)。
- **当前影响 / Workaround**：
  1. `validatePlaceholders` 仅对 URL/Header 做原始子串检查，不检查 `PercentDecoded` / `JsonUnescaped` / `BasicAuthDecoded` 等编码变形及请求体中的占位符外泄试探；
  2. 检测到越权使用占位符仅返回单次 `403`，缺少自动终止失陷沙箱的熔断动作；
  3. 代理拒绝返回纯文本错误，Coding Agent 难以结构化识别“策略拒绝 vs 上游故障”；宿主内存中的 secret 真值为 Go `string` 无法显式清零。
- **强化方案**（参考 Microsandbox）：
  - 增加跨 chunk 滑窗的**编码占位符外泄检测**（`Raw` / `PercentDecoded` / `JsonUnescaped` / `BasicAuthDecoded`），覆盖非授权头与请求体试探；
  - 为凭据策略增加分级违规动作 **`Block` / `BlockAndLog` / `BlockAndTerminate`**（发现外泄试探可立即吊销并终止失陷沙箱）；
  - 代理策略拒绝返回面向 Agent 可读的结构化 JSON `403`（`{code: "network_policy_denied" | "secret_policy_denied", message, domain}`，可选定制提示语）；
  - 宿主内存中的密钥材料改用可显式擦除的字节切片，在 `Revoke`/`Close` 时主动清零。

<a id="item-2-35"></a>
#### 2.35 流量自动唤醒（Auto-Resume）Singleflight 脱离首请求取消与有界等待队列
- **现状定位**：[internal/dataplane/auto_resume.go](internal/dataplane/auto_resume.go#L12-L29) 使用不感知 `ctx` 的 `wakeupLocks.Lock(id)` 串行化透明唤醒，并直接把首个请求的 `ctx` 传给 `p.sandbox.Resume`。
- **当前影响 / Workaround**：
  1. 并发 Preview / Connect 流量打到已暂停沙箱时，若首个请求中途断连或超时，会直接取消正在执行的 `Resume`，连带让后续排队请求反复重新唤醒；
  2. 等待 `wakeupLocks` 的调用方无法响应自身 `ctx` 取消；面对正在 `pausing` 的过渡态或瞬时容量紧张，缺少有界退避排队与过载卸载语义。
- **强化方案**（参考 E2B `client-proxy` `resume_flight` & `parking`）：
  - **脱离首请求的 Singleflight**：按 `(sandboxID, target, credentialDigest)` 合并并发唤醒 flight，使用 `context.WithoutCancel` 脱离首请求连接取消并设定总超时上限（如 90s），同时限制“所有等待者已离开但仍在跑完当前尝试”的 detached flight 上限（如 64），超限立即取消防资源泄漏；
  - **有界等待队列（Resume Parking Lot）与防惊群卸载**：首次尝试遇瞬时容量不足或 `pausing` 过渡态时，将等待者纳入有界 parking lot（如上限 512、重试预算 15s）按退避重试；队列满卸载时返回 `503` + 明确错误码（如 `resume_queue_full`）且**刻意不带 `Retry-After`**，避免浏览器或客户端按固定秒数同步惊群回潮；过渡态按接口类型返回清晰状态码（避免与业务/控制层 `409` 语义混淆）。

<a id="item-2-36"></a>
#### 2.36 快照前 Guest Agent 探活与“失联客体”分级策略（`guest_unresponsive` + 冷启救援）
- **现状定位**：[internal/sandbox/capture.go](internal/sandbox/capture.go) 在 `pause`/`checkpoint`/`fork` 前未探测 `sandbox-agent` 存活状态，也不区分“VMM 存活但 guest 内核或 agent 已僵死”的异常态。
- **当前影响 / Workaround**：若 guest 内部死锁、严重 OOM 抖动或 agent 挂死，直接抓取内存快照会把不可用状态原封不动封存，后续 `resume`/`fork` 会反复拉起“出生即死”的沙箱。
- **强化方案**（参考 E2B `admitEnvd` & `envdUnresponsiveAtPause`）：
  - **快照前非破坏性探活**：在 `pause`/`checkpoint`/`fork` 进入破坏性阶段前通过 Control `2046` 做有界健康探针，并精细区分已关机/已退出/并发操作，避免误将正常生命周期冲突归为客体僵死；
  - **按操作类型分级处置**：
    - `checkpoint`/`fork` 与未来 `fs-only` 对失联客体一律强拒绝（保持原态），防止复制僵死分支或未 quiesce 抓盘；
    - 内存 `pause` 支持 `require_healthy_guest` 严格模式（拒绝并保持运行）与默认标记模式（持久化 `guest_unresponsive=true` 元数据，auto-pause 可附带宽限期）；
  - **阻断脏内存复原 + 保留冷启救援**：对带 `guest_unresponsive` 标记的快照，普通内存 `resume` 与流量自动唤醒直接返回 `409` 拒绝拉起僵死内存，仅允许显式无内存冷启（结合 **[2.33](#item-2-33)**）或离线工作区提取救援数据，并跳过对其的预取采集。

---

### P2：镜像生态、存储/内存效率、可观测性与治理

<a id="item-2-9"></a>
#### 2.9 Warm Pool 在线动态调参与并发补池（由 P1 降级）
- **现状定位**：[internal/sandbox/warm_pool.go](internal/sandbox/warm_pool.go) 的 `warmTargets` 仅在启动时静态传入，且 `MaintainWarmPool` 串行补池。
- **当前影响 / Workaround**：变更热点模板预热池大小需重启 daemon；大池高突发流量下串行补池可能追不上消耗速率。
  - *降级原因*：随着 **[2.1](#item-2-1)**（热路径去全量 SHA-256）、**[2.2](#item-2-2)**（PKI 持久化）与 **[2.3](#item-2-3)**（Preview 密钥持久化）落地，按需 golden 克隆延迟与 daemon 无缝重启代价均已大幅降低，单机现阶段并非刚需。
- **强化方案**（参考 CocoonStack，精简边界）：仅在高频热切换模板或大池突发流量场景下，通过管理 UDS / API 在线更新 `warmTargets`、在 `Claim`/调参后事件唤醒并有界并发补池；**默认不做** post-clone warmup（需绕行 `quiesced` 状态且写脏页破坏 COW 内存共享）与 `warm_max` 自适应水位。

<a id="item-2-13"></a>
#### 2.13 OCI 镜像导入能力扩展（现代镜像兼容性与并发度）
- **现状定位**：[docs/image-materialization.md](docs/image-materialization.md#L93)、[docs/image-materialization.md](docs/image-materialization.md#L124)、[internal/host/erofs/plan.go](internal/host/erofs/plan.go#L86-L128)、[internal/image/service.go](internal/image/service.go#L81)。
- **当前影响 / Workaround**：
  1. 仅支持本地 OCI layout 目录导入，无内置远端 Registry Pull（需外部用 `skopeo`/`crane` 预拉取）；
  2. **拒绝 `zstd` 压缩层**（现代 BuildKit/Docker 镜像越来越普遍）；
  3. **硬上限 16 层**（大量常规 Python/Node/AI 镜像超过 16 层，需外部预先 squash）；
  4. `image.Service.Import` 持有全局单把 `s.mu.Lock()`，多镜像导入完全串行。
- **强化方案**（参考 Microsandbox）：
  - 补齐流式魔数检测的 `zstd` / `gzip` 层解压支持；
  - **突破 16 层上限**：除导入期可选 squash 外，评估 Microsandbox 的 **EROFS chunk-indexed `fsmeta` + 单 VMDK（`twoGbMaxExtentFlat`）拼接**方案（或按需扁平 ext4 物化），在保留逐层 `diff_id` 去重缓存的前提下把全部只读层收敛为单块虚拟设备，彻底消除 16 设备 PCI 上限；
  - 将全局导入锁细化为按 digest/layer 的文件键锁；按需增加受控的 Registry Pull 客户端（含私有仓库凭据接入）。

<a id="item-2-14"></a>
#### 2.14 受管独立持久化数据卷（Managed / Dataset Volumes）
- **现状定位**：目前只有随 sandbox 生灭的 `upper.raw`，缺少跨 sandbox 持久复用或只读共享的数据卷（代码仓缓存、依赖缓存、模型权重/数据集）。
- **强化方案**（参考 CubeSandbox、CocoonStack & Microsandbox）：
  - 在单机内优先落地受管 Volume 资源（独立 DB 表 + 跨沙箱引用计数，pause 扣减、resume 重挂、`refcount != 0` 删除返 `409` + 受控根目录路径校验），初期不引入复杂外部 CSI 插件生态；
  - 区分三类卷语义：**Owned Volume**（随沙箱生灭、可纳入快照/分叉）、**Named Volume**（独立生命周期、多沙箱共享、禁快照）与**单文件只读绑定**（类似 `SingleFileFs`，仅暴露单 inode 不暴露父目录兄弟文件），动态后端凭据仅传 `cred_ref` 引用名而非明文密钥；
  - 只读共享卷采用只读 `virtio-blk` / EROFS，读写卷采用独占 `virtio-blk` 或受控 `virtiofsd`（支持按需运行时 `virtiofs` 热插拔，frozen 态拒绝、RO 不可原地升 RW、失败回滚 PCI 设备；客体挂载按父先于子排序）；
  - **Fail-Closed 宿主清理与 `virtiofs` / 网络卷边界**（补充参考 E2B `nfsproxy/lifecycle` & `chrooted`）：
    - 绝不对包含挂载点的 staging 目录调用 `os.RemoveAll`，须通过 `mountinfo` 规范化路径核验 + `umount2(MNT_DETACH)` 确认零残留挂载后，仅允许自底向上 `rmdir` 空目录，遇非目录/符号链接立即中止，防误删宿主或共享卷数据；
    - `virtiofs` / 宿主文件代理后端强制 `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)`、宿主侧只读强制与 `xattr` 白名单过滤（仅放行必要 `user.*`，屏蔽 ACL/SELinux/file caps）；
    - 若未来引入网络/代理型卷挂载，导出路径强制绑定 `/<lifecycle_id>/<volume_name>` 并在准入时二次复核归属，防止排队/重试的旧挂载请求跨槽位复用串租户；沙箱释放时先同步废止路由与句柄、底层物理根 FD 异步后台关闭并监控未完成回收计数，避免卡死的外部存储阻塞整个沙箱释放；
  - **强一致性边界**：明确外部 Named 卷不在 VM 内存快照一致性范围内，挂载外部可写卷的实例显式禁止 `fork` / `checkpoint` / `fs-only`。

<a id="item-2-15"></a>
#### 2.15 内存回收（`virtio-balloon`）与可写盘空间回收（DISCARD / `fstrim`）
- **现状定位**：[internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L171-L202)、[internal/host/ch/disks.go](internal/host/ch/disks.go#L63-L70)。
- **当前影响 / Workaround**：长驻沙箱释放的大块空闲内存无法主动返还宿主机；沙箱内构建再删除临时大文件后，稀疏 `upper.raw` 不会通过 discard/punch-hole 收缩，导致后续 `pause`/`checkpoint` 快照体积虚高。
- **强化方案**（参考上游 CH & CubeSandbox）：基于上游 Cloud Hypervisor 已原生兼容 `CopyOnWrite` 的 `virtio-balloon`（默认 `size: 0, free_page_reporting: true`，利用 `MADV_DONTNEED` 释放私有副本页）接入内存回收，并评估按模板向 guest 内核按需注入 `damon_reclaim` 参数（带 cmdline 冲突校验与 x86_64 3 GiB PCI hole 边界约束）主动回收冷内存；为 `upper.raw` 评估启用 `discard` 或在 `quiesce`/`capture` 前执行受控 `fstrim`。

<a id="item-2-16"></a>
#### 2.16 可观测性、有界控制台日志与生命周期事件
- **现状定位**：已有 [internal/dataplane/audit.go](internal/dataplane/audit.go)（JSONL 出网审计）、`GET /v1/status`、`siloctl admin doctor`；[internal/host/ch/cloudhypervisor_linux.go](internal/host/ch/cloudhypervisor_linux.go#L64-L66) 默认 `ConsoleMode="Null"` 防写爆磁盘，但启动排障较盲；无标准指标暴露、租户级资源查询与事件推送。
- **强化方案**（参考 CubeSandbox、CocoonStack、Microsandbox & E2B）：
  - **双视角 Prometheus `/metrics` + Metrics Epoch**：
    - 同时暴露宿主机视角（容量水位、三层交付命中率与耗时直方图、capture/pause 耗时、COW 占比、每 VM cgroup `host_resident`/CPU throttling、egress 放行/拒绝/注入与网络丢包/会话计数、GC 与 `quarantined` 计数）与客体视角（`memory.available`、`upper.used` vs `upper.host_allocated` 稀疏膨胀监控）；
    - 在 create/clone/resume/rollback 时推进 `metrics_epoch` 并做首样本基线扣减（防模板构建历史污染与回滚 Counter 倒退），暂停/扩容期做新鲜度失效防下溢；后台采样与 scrape 解耦，限制 `/metrics` 最大并发抓取并控制标签基数（默认不含高基数 `run_id`/`pid`）；对接 OTel 导出高基数按租户/沙箱计数与直方图时优先采用 **Delta temporality**（由采集器端做 `deltatocumulative`），防止长驻进程内存随历史租户线性膨胀；
    - **访问日志与链路脱敏**：访问日志和 Trace 仅记录路由模板（如 `/v1/sandboxes/:id`），严禁记录原始 URL path/query 参数与校验被拒的请求体，防止用户凭据或敏感参数泄入可观测系统；
    - 面向租户/SDK 暴露单沙箱轻量资源统计接口（CPU/内存/可写盘用量）。
  - **有界 Guest 控制台日志与追踪**：实现按 VM 限额（如 1–4 MiB）的环形/轮转 `hvc0` 日志捕获器；可选经 vsock 定期拉取 guest 有界（如 256 条）OTel span，免去 guest 直连采集器。
  - **轻量生命周期 Webhook / 事件流**：遵循“仅观察已提交状态、有界队列、幂等事件 ID、投递失败不回滚主业务”原则，使用复合游标 `(cursor_ms, cursorSeq)` 防同毫秒漏事件，并对 Webhook 投递实施**严格 SSRF 防护**（禁私网/元数据/混合 DNS 结果、拨号钉死已检 IP、禁重定向与环境代理、响应体 8 KiB 上限）与标准 HMAC 签名。

<a id="item-2-17"></a>
#### 2.17 安全运维治理：Token / TLS 热轮换、API 限流与 SQLite 长期维护
- **现状定位**：[cmd/silo/main.go](cmd/silo/main.go#L94-L104)、[cmd/silo/main.go](cmd/silo/main.go#L221-L227)、[internal/auth/authentication.go](internal/auth/authentication.go#L40-L67)、[internal/api/http.go](internal/api/http.go)、[internal/store/state_linux.go](internal/store/state_linux.go#L157-L160)。
- **当前影响 / Workaround**：
  1. `root` token 与服务端 TLS 证书只在启动时加载，无热重载；租户仅存单个 `token_digest`，轮换瞬间会立即踢掉存量客户端；
  2. HTTP API 层无每租户/每 IP 速率限制与认证失败防爆破；重同步端点（`builds`/`fork`）耗时较长时无异步进度查询；
  3. SQLite WAL 缺少周期性 `PRAGMA wal_checkpoint(TRUNCATE)` 兜底，`terminated` 历史 sandbox 行无自动清理策略。
- **强化方案**（参考 CubeSandbox & E2B）：支持 `SIGHUP` 热重载 TLS 证书与 admin token；租户支持双 token 过渡窗口与可选只读 `viewer` 角色（仅放行读操作并在沙箱详情中自动剥离访问 token 与 egress 注入头）；API 入口实施**读（GET/HEAD）/写（POST/PUT/PATCH/DELETE）分离令牌桶**且支持新限流策略 **`shadow` 观测模式**（仅记录决策与指标不拦截，平滑灰度上线），防止高频状态轮询饿死生命周期写操作（高频列表查询可按需引入极短窗口单机请求合并）；增加按 `(sandbox_id, execution_id)` 的 **Per-Sandbox GCRA Pause 频率限制**（并发重入按 `execution_id` 去重、超时自动 pause 豁免，防高频 pause/resume 抖动打爆存储 I/O）；guest 侧访问令牌存放在 mlock/可擦除内存并及时擦除初始化请求体；在维护周期加入有界 WAL checkpoint，并对 `terminated` 历史行采用**单次有上限分批（如 `max_per_pass=5000`、`batch=500`）+ `dry_run` + DELETE 谓词二次校验防复活竞态**的归档清理。

<a id="item-2-18"></a>
#### 2.18 快照冷归档（Archive）与跨机导入导出
- **现状定位**：`pause` 产生的 sleep snapshot 与 published checkpoint 均常驻本地磁盘。
- **强化方案**（参考 CocoonStack `sandboxd archive`、Microsandbox `.msb` & E2B `peerclient`/`byte_rate`）：
  - 支持将冷快照分代上传至对象存储或共享存储，完成后原子切换 metadata 并释放本地磁盘空间，唤醒时拉回；
  - 支持稀疏 PAX tar 与**增量 `--since` 归档包**（省略共有盘层与 RAM 块、支持无序批量导入）及稀疏感知 BLAKE3 Merkle 完整性校验，解决本地容量上限与跨机迁移，同时不破坏单机 SQLite 核心；
  - **跨机传输优先级限速**：若未来支持节点间 P2P 拉块或热迁移，发送/接收端采用不预支令牌的加权优先级令牌桶（缺页 `demand` 读绝对优先于后台拷贝，如 4:1 权重 + 预留带宽），并将后台读切片（如 256 KiB）使缺页命中时可即时升级为高优先级，防止后台同步饿死正在恢复的 VM；
  - **留底备选（用户态 NBD 远端按需块设备 & 后台延迟盘封存）**：单机本地路径继续优先坚持只读 EROFS + `upper.raw` reflink；若远期出现跨机/对象存储按需加载大镜像或将 rootfs diff 移出 `pause` 关键路径（类似 E2B `Deferred Rootfs Export`）的需求，保留**用户态 NBD 块设备**作为备选评估方案（须显式权衡内核 NBD netlink attach 的节点级全局锁 vs ioctl 模式每附着设备占用一个停泊线程的开销）。

<a id="item-2-19"></a>
#### 2.19 单模板动态规格扩容（低优先 / 有条件）
- **现状定位**：[internal/host/ch/cloudhypervisor_execution_linux.go](internal/host/ch/cloudhypervisor_execution_linux.go#L172-L175) 固定 `BootVCPUs == MaxVCPUs`，[internal/host/storage/cow_linux.go](internal/host/storage/cow_linux.go#L86) 严格禁止 `HotplugSize` 与多 zone。
- **当前 Workaround**：短期优先使用 OCI 镜像 + 少量固定规格 golden snapshot，或通过 **[2.14](#item-2-14)** 受管数据卷（以及按需 **[2.33](#item-2-33)** FS-only 快照）满足跨规格需求，避免动摇静态单 zone 私有 COW 拓扑校验。
- **强化方案**（参考 CubeSandbox 实测约束、Microsandbox `ResizeTracker` & E2B `cgroup`/`cpus`/`memory_shrink`）：仅当确有“同一热快照在线交付多档规格”需求时，再审慎引入受控 `max_vcpus` + 内存热插槽，同步扩展 `ValidateCOWTopology`，并明确以下工程约束：
  - 仅限 `x86_64`（ARM64 显式拒绝）；CH 单 VM 硬上限 **8 个 ACPI 内存热插槽**（超限须经 `fs-only` 重置）；
  - 严控 `max_vcpus` 上限（实测每多 1 个 possible vCPU 白耗 ~0.5 MiB guest `Percpu`/`Slab` 内存，对小规格沙箱影响显著）；采用 **threaded `vcpu` 子 cgroup 的 `cpu.max`** 仅约束 VMM vCPU 线程而不伤宿主 I/O 与控制线程；客体逐核下线 CPU 前先将可移动 IRQ 迁离目标核并将不可移动 IRQ（`virtio_mem`/`virtio_balloon`/`virtio_rng`）钉在 CPU0，防 IO-APIC 屏蔽丢边沿中断；
  - 内存扩容后首次快照必退化为全量/`SparseFull`；若未来借助 `virtio-mem` 支持 **Resume 期内存缩容（Shrink-at-Resume）**，先在客体仅回收 `Inactive(file)`（`SwapTotal == 0`）并上报工作集 + `struct page`（每 4 KiB 占 64 B）预留安全下限，再按 128 MiB 槽位拔出并在宿主侧按 2 MiB `FALLOC_FL_PUNCH_HOLE` 归还大页；
  - 引入类似 `ResizeTracker` 的异步收敛观测屏障（host + guest 双端确认），避免调用方把“请求已受理”误判为“客体规格已生效”。

<a id="item-2-27"></a>
#### 2.27 生命周期语义增强：持续活跃保活、`idle_timeout`/`max_duration` 拆分、`Draining` 态与 `paused` 配额释放
- **现状定位**：[types/types.go](types/types.go#L87-L90) 与 [internal/dataplane/admission.go](internal/dataplane/admission.go#L203) 的 `AutoRenew` 仅在连接/预览入场时续租一次，不随长连接/持续流量刷新；租约未拆分空闲超时与绝对寿命上限；无单沙箱 `Draining` 状态；`paused` 态占压宿主配额无弹性释放比例。
- **强化方案**（参考 CubeSandbox & Microsandbox）：
  - 支持可选的**流量/活跃度驱动空闲超时**（在预览入口/出口按 1s 合并刷新 `last_active`，或由活跃 exec/job 输出续活），同时明确分离 **`idle_timeout`**（不因健康检查 `ping` 重置，显式 `touch` 才续活）与硬上限 **`max_duration`**；
  - 区分单调延长语义（剩余时间不足 `N` 秒才延后，绝不缩短更长 deadline）与显式覆写 deadline；
  - 引入单沙箱 **`Draining`** 状态（拒绝新命令/连接，待在途任务结束后优雅 `pause`/`stop`）；
  - 支持可配置的 **`paused_resource_release_ratio ∈ [0, 1]`** 按比例释放 `paused` 沙箱占用的 CPU/RAM 预算，唤醒时执行准入检查（宿主容量不足返回可重试 `409`）。

<a id="item-2-28"></a>
#### 2.28 组件能力声明、冻结前非破坏性预检与变更 Dry-Run 规划器
- **现状定位**：当前 `pause`/`checkpoint`/`configure` 直接进入冻结或围栏变更路径，缺少统一的构建期能力清单与冻结前只读预检，也没有变更前 `dry-run` 影响分类。
- **强化方案**（参考 CubeSandbox & Microsandbox）：
  - 随二进制/宿主运行时暴露静态只增不改语义的能力声明（`capabilities`），配合冻结前非破坏性预检（如 `CheckPauseAllowed` + 稳定错误码），在**不冻结 guest** 前提下提前拒绝不支持或存在阻塞资源的 `pause`/`fs-only`；
  - 为沙箱配置变更增加 **Dry-Run 规划器**，将每个待改字段分类为 `live` / `next_start` / `requires_restart` / `unsupported`，混合不兼容补丁原子拒绝。

<a id="item-2-29"></a>
#### 2.29 结构化崩溃归因、脏盘 `e2fsck` 修复、主动健康探针与模板钩子
- **现状定位**：[types/types.go](types/types.go#L139) 仅有非结构化 `LastError` 字符串；尚无保留可写盘冷重启前的 ext4 修复、无主动健康探针与退避重启状态机。
- **强化方案**（参考 CubeSandbox & E2B `fc/exit`、`rootfs/fs_recover`、`host/oom`）：
  - 将诊断归因与生命周期解耦，记录宿主主动发送的信号掩码以准确区分主动停机与外部 OOM/SIGKILL/内核故障信号，暴露结构化 **`error_reason`**（如 `Completed` / `OOMKilled` / `SandboxCrashed` / `GuestReset` / `GuestPowerOff` / `PauseFailed`）与 **`restart_status`**（`Never`/`OnFailure`/`Always`、指数退避、`max_restarts` 与稳定运行自动清零）；客体 OOM 监控尾随 `/dev/kmsg` 时仅接受内核态优先级 `0–7` 且锚定内核 OOM 前缀，防止用户态伪造；
  - 明确区分 **`guest_reset`**（可按策略沿用原盘与网络就地热重启，上限如 3 次防重启风暴）与 **`guest_poweroff`**（保留磁盘直至显式清理或转为 disk-only pause）；
  - **无特权 Jail 脏盘日志重放**：保留 `upper.raw` 触发冷重启前，在最小权限 `systemd-run` jail（`DynamicUser`、禁网/禁特权、仅暴露目标块设备、`stdout`/`stderr` 丢弃防租户文件名泄入日志）中执行有界 **`e2fsck -p -E journal_only`**（仅重放日志，耗时只与 journal 成正比，且瞬时设备/I/O 错误保持可重试绝不误判死盘）；全盘扫描修复（`-fy`）仅作为显式 opt-in 路径，不可修复时以明确错误转入 `GaveUp` 防止无限崩溃循环；
  - 可选支持应用级 HTTP/TCP Liveness Probe 与模板级有界预算 `postStart`/`preStop` 钩子（持久化防重入标记，跳过 snapshot/resume 路径）。

<a id="item-2-30"></a>
#### 2.30 Sandbox 元数据过滤分页与 Checkpoint/模板稳定别名（Aliases）
- **现状定位**：[types/types.go](types/types.go#L118-L151) 中 `Sandbox` 缺少用户自定义 `metadata`/`labels` 字段，`GET /v1/sandboxes` 与 `GET /v1/checkpoints` 缺少条件过滤与游标分页；golden snapshot 仅靠不可变 ID 引用。
- **强化方案**（参考 CubeSandbox）：
  - 为 Sandbox/Checkpoint 增加有界 `metadata` 键值，`GET /v1/sandboxes` 支持按 `metadata` 键值、多 `state` 过滤与游标分页（`next_token`）；
  - 增加指向已发布 Checkpoint/golden snapshot 的**可变稳定别名（Aliases）**（如 `python-runtime -> snap-xxx`），新构建验活后原子切换别名实现零停机蓝绿发布，不影响存量沙箱。

<a id="item-2-31"></a>
#### 2.31 在线 Root Disk 扩容、宿主全局写回预算与 NUMA 拓扑放置/预热池
- **现状定位**：`upper.raw` 大小在创建时按 `Shape.DiskMiB` 写死；多 VM 并发磁盘写缺少宿主全局页缓存写回节流；高密度多路服务器上 VMM 无 NUMA 亲和放置，高频 `Fork` 每次新建/销毁 netns/tap/cgroup。
- **强化方案**（参考 Microsandbox & CubeSandbox）：
  - **在线/离线 Root Disk 扩容**：由 `sandbox-init` 预钉挂载/设备 FD，在 `virtio-blk` 扩容后于 guest 内执行 `EXT4_IOC_RESIZE_FS`（配合 `BLKGETSIZE64` 收敛）实现免重启扩盘，避免 Agent 构建写满 `upper.raw` 中断任务；
  - **宿主全局写回预算（`WritebackPressureGuard`）**：限制并发 VM 聚合脏页写回压力，协同失败时 fail-closed 降额，退出前 `fsync` 保留 FD 再释放预算；
  - **NUMA 拓扑放置与资源预热池**：在多路宿主机支持 NUMA 亲和 CPU/内存放置（`Spread`/`Compact`/`StrictSingle`）与按 `numa<N>` 子树预热的 Cgroup/TAP 池，降低高并发 `Fork` 时的跨 NUMA 访存抖动与内核锁竞争。

<a id="item-2-37"></a>
#### 2.37 客体 Agent 零停机升级路径（同 PID `execve` 热交接 & 离线无挂载替换）
- **现状定位**：存量长周期休眠沙箱及已发布 golden checkpoint 均绑定捕获时的旧版 `sandbox-agent`，一旦 `sandbox-agent` 修复安全漏洞或新增协议原语，存量休眠沙箱只能销毁重建。
- **强化方案**（参考 E2B `envd/upgrade`、`rootfs/envd_swap` & `envdbin/cache`）：
  - **冷启离线无挂载替换**：针对冷启/无内存恢复路径，严禁在宿主机内核 `mount` 不可信租户 `upper.raw`；Silo 可优先利用只读 EROFS + OverlayFS initramfs 分层特性在只读层/挂载前注入新版 `sandbox-agent`，若需原地修改 ext4 可写盘则采用无特权 `systemd-run` jail + 用户态 `debugfs` 的 5 步“不致砖”事务（大小护栏 → dump 原文件算 SHA-256 → 写入并置可执行位 → 读回复核 → 异常自动回滚），并配合节点本地二进制缓存（缓存未命中时顺延至下次恢复而非阻塞当前启动）；
  - **热恢复同 PID `execve` 交接**（按需评估）：针对带内存快照的长驻沙箱，可经 Control `2046` 流式下发新版二进制，在冻结 workload cgroup 后将活跃子进程表、最近退出码、stdio/PTY FD（`dup3` 保留并持 fork 锁防泄漏）、FS watcher 与默认 env/workdir 序列化至 tmpfs handover 文件并同 PID `execve` 替换自身；新版启动后在宿主重新完成控制面校验前保持 fail-closed 冻结，确保无未鉴权执行窗口。

<a id="item-2-38"></a>
#### 2.38 声明式工作负载身份（Workload Identity / 短时 JWT-SVID，免静态密钥落盘）
- **现状定位**：[internal/egress/secrets.go](internal/egress/secrets.go) 当前仅支持静态第三方 API Key 注入，缺少面向云服务、内部微服务或上游 API 的短时动态工作负载身份签发与注入。
- **强化方案**（参考 E2B `iam.tokens` & `networktransform`）：
  - 支持在沙箱/模板配置中声明 `iam.tokens`（按目标 `audience` 与 `JWT-SVID` 类型定义），控制面绝不向 guest 写静态凭证文件；
  - 由宿主机 egress 代理在出网时通过占位符（类似 `${silo.identity.tokens.<name>}`）动态签发并注入短时令牌，所有身份声明（`tenant_id`、`sandbox_id`、`execution_id`、`template_id`）均由宿主权威状态派生；
  - 持久化配置跨 `pause`/`resume` 保留，且 **`fork` 出的子沙箱自动以新 `sandbox_id` 与独立 `execution_id` 派生身份**，杜绝子分支冒用父沙箱身份，与 Silo “凭据不出宿主、不进 guest”的安全底线完全一致。

---

### P3：Guest 运行时打磨、开发者生态与远期多节点演进

<a id="item-2-20"></a>
#### 2.20 Guest 轻量无 `systemd` 直启模式与进程/会话边界加固
- **现状定位**：[guest/README.md](guest/README.md#L17-L23)、[guest/README.md](guest/README.md#L55)、[guest/README.md](guest/README.md#L75)、[protocol/README.md](protocol/README.md#L93-L113)。
- **当前影响 / Workaround**：
  1. `sandbox-init` 硬编码最终 `exec /usr/lib/systemd/systemd --system`，提高了复用标准容器镜像（Alpine/Python/Node 官方镜像）的改造成本，也增加了冷启动时间；
  2. 子进程调用 `setsid()` 脱离进程组可逃逸单次 RPC 清理；持久 `session` 写死 `/bin/sh` 且依赖保留 `fd 3`。
- **强化方案**（参考 Microsandbox）：
  - 默认由 `sandbox-agent` 直接承担 PID 1 与僵尸回收（开箱即用标准 Alpine/Python/Node OCI 镜像），保留可选 pre-runtime `fork+exec` handoff 到 `systemd`（支持候选探测）；
  - 进程管理采用 `(pid, generation)` 防止 PID 复用误杀信号，并采用分批 `waitpid(-1, WNOHANG)` 防止 fork-bomb 饿死主循环；
  - 结合 **[2.24](#item-2-24)** 的 cgroup v2 `cgroup.procs` FD 归组机制收口 `setsid()` 逃逸子进程；支持 `session_create` 选择 shell（如 `/bin/bash`）。

<a id="item-2-21"></a>
#### 2.21 Guest Workload 协议增量原语
- **现状定位**：[protocol/README.md](protocol/README.md) 已覆盖 `exec`（含 `detach=true`、1 MiB 环形缓冲、`proc_logs`/`proc_attach`）、持久 `session`、PTY、基础 `fs_*` 与 `port_forward`。
- **强化方案**（参考 CocoonStack `silkd`、CubeSandbox `cube-envd` & Microsandbox）：
  - **流式目录树推送/拉取（tar-stream `tree_push` / `tree_pull`）**：替代上层拼装 `exec tar`，自带路径穿越边界与传输大小限制；
  - **文件变更监听（`fs_watch`）**：带 ready-ack，服务 Coding Agent 与热重载场景；
  - **大文件传输与分片原语**：为大文件/TCP 增加绕过 JSON 序列化的原始块通道（类似 `BulkRecord`），并支持预签名 Range 下载与原子分片合并（`files/compose`）；
  - **后台任务增强**：为 `detach` 任务补齐持续流式 stdin（`StreamInput`/`CloseStdin` 半关闭，当前 Silo `detach=true` 会立即关闭 stdin）与 `tag` 选择，配合带租约的多客户端 `proc_attach`（自动重启策略归入 **[2.29](#item-2-29)**）；
  - **可选宿主终结的 SSH/SFTP 通道**：提供标准 `ssh`/`sftp`/`ProxyCommand` 体验而无需在 guest 内安装 `sshd`。

<a id="item-2-22"></a>
#### 2.22 多语言 SDK、MCP Server 与外围薄 E2B 兼容层
- **现状定位**：目前仅有 Go [sdk/](sdk/) 与 `siloctl`。
- **强化方案**（参考 CocoonStack、CubeSandbox & Microsandbox）：
  - 基于现有 HTTP + `sandbox-v1` 帧协议补齐 **Python（优先纯 stdlib）与 TypeScript SDK**，借鉴 Microsandbox 将协议类型、客户端 framing 与 schema 快照拆为语言无关共享包并建设跨语言 golden wire fixtures 自动化校验；
  - 提供 **MCP Server** 方便直接接入各类 Coding Agent；
  - 如有存量框架接入需求，在 Silo 外围提供薄 **E2B 兼容 HTTP 适配层**，保持 Silo 原生 API 简洁稳定。

<a id="item-2-23"></a>
#### 2.23 未来多节点扩展路径（按需规划，不侵入单机核心）
- **中小规模无中心 Mesh**（参考 CocoonStack `memberlist`）：在 Silo 外围通过 gossip 广播各节点热池与剩余容量，入口按归属节点重定向/转发，活跃 VM 状态仍由各节点本地 SQLite 独占管理。
- **K8s 大规模集群**（参考 `sandbox-operator`）：采用 **L3 聚合 APIService** 模式，由聚合层 scatter-gather 各 Silo 节点库存，避免把每个活跃 Sandbox 写入 etcd。

<a id="item-2-32"></a>
#### 2.32 客体纵深防御：受限安全档（`Restricted`）与基线/按 Exec `RLIMIT`s
- **现状定位**：[protocol/README.md](protocol/README.md#L14) 已将 workload 命令降权至 UID/GID 1000 + `PR_SET_NO_NEW_PRIVS`，但未按安全档位裁减 capability bounding set 与挂载属性，也缺少 PID 1 基线及按 Exec 透传的 `RLIMIT` 约束。
- **强化方案**（参考 Microsandbox）：提供可选 `SecurityProfile=restricted`（`PR_CAPBSET_DROP(CAP_SYS_ADMIN)`、用户挂载强制 `nosuid,nodev`），并支持 PID 1 基线与按 Exec 透传 `RLIMIT_CPU`/`NPROC`/`NOFILE`/`AS`/`FSIZE`/`MEMLOCK`，防止单条失控命令在 guest 内 fork bomb 或耗尽文件描述符。

<a id="item-2-33"></a>
#### 2.33 FS-only 快照（`FIFREEZE`/`FITHAW`，由 P1 2.7 拆出降级 / 有条件）
- **现状定位**：当前所有 checkpoint 均为完整 VM 快照（强绑定内存状态、固定 `Shape` 与 CH 兼容性 ID）。
- **拆分与降级原因**：
  - `upper.raw` 是混杂了 OverlayFS `upperdir`/`workdir`、`/etc`/`/var`/`systemd` 状态的整机脏层，强绑定精确 `image_digest`（升级基础镜像依然失效），且 `FIFREEZE` 仅保证 ext4 journal 一致而非应用层一致；
  - 将 `fs-only` 混入统一 `Checkpoint` 会破坏 Silo 现有“任意快照均可瞬时 `Claim`/`Fork`/`Rollback`/`WarmPool`”的纯粹不变量，并引入 `FIFREEZE` 宿主异常导致活 VM 写死锁的高风险内核面；
  - 跨规格/跨升级的工作区持久化优先走 **[2.14](#item-2-14) 受管独立数据卷**，跨规格环境模板优先走 OCI 镜像 + 少量固定 Shape 的 golden snapshot。
- **启动条件**：仅当产品明确需要“把整台沙箱当有状态宠物机长期使用（允许任意系统盘修改），并在长周期休眠或 CH/内核升级后免重建保活存量沙箱”时再启动。
- **备选强化方案**（参考 CubeSandbox & Microsandbox）：
  - 新增 `mode=fs-only` 快照（仅持久化 `disk.raw`，恢复时经 `CopyFileReflink` 预置 `upper.raw` 走 `startColdVM`，允许覆盖 `VCPUs`/`MemoryMiB` 且不校验 CH `Compatibility`）；
  - **强一致冻结与防死锁**：在 Control `2046` 增加 `fs_freeze` / `fs_thaw`，仅针对 `/run/sandbox-boot/writable` 执行 `FIFREEZE`（校验 `/proc/self/mountinfo` 与 `fstat.st_dev` 一致、拒绝冻结 `/`、仅允许 `ext4`、单次限一个冻结句柄，并附带 guest 侧有界超时 watchdog 自动解冻防孤儿死锁），待宿主短暂暂停并 reflink 完成后幂等 `FITHAW`（`EINVAL` 视为已解冻）；按需支持 `GuestFlush`（`auto` / `required` / `skip`）；
  - **显式拒绝矩阵**：`rollback`、`WarmPool` 与挂载外部可写卷的实例显式拒绝 `fs-only`；`paused` 源不自动唤醒；Snapshot Group 单调 `head` 留待 **[2.18](#item-2-18)** 跨机归档一并评估。

---

## 4. 明确不引入的反模式（Non-Goals）

1. **不引入 `containerd + Shim v2 + 双 guest agent`**：这是 CubeSandbox 为复用容器生态承担的复杂度，Silo 的 EROFS + 单二进制 `sandbox-agent` 路线更轻量且安全边界更清晰。
2. **不在单机阶段拆分多套外部存储（如 `SQLite + Redis` 或 E2B 式 `PG + Redis + ClickHouse + River + LaunchDarkly`）**：跨库对账、分布式锁与冷切换升级包袱会直接破坏 Silo 单写者事务一致性与确定性崩溃恢复的核心工程优势。
3. **不自研 SPDK / NVMe-oF 块存储（如 `CubeS3lvol`）**：资源与运维成本过高（CubeSandbox 自身也已在 v0.9 弃用并转向 JuiceFS/对象存储）；跨机共享应优先基于对象存储/共享文件系统 + 兼容性校验（用户态 NBD 远端按需块设备保留在 **[2.18](#item-2-18)** 留底评估，不在此一刀切否决）。
4. **不做控制面与 VMM 引擎的跨进程 CLI 割裂**：避免出现类似 CocoonStack 因 `sandboxd → cocoon CLI` 分层而被迫限制 `direct`/bridge 模式快照与休眠能力的问题。
5. **不将控制面与业务数据面混跑在同一客体 IP 端口上**：E2B 的 `envd :49983` 同时暴露 `/init`、`/freeze`、`/upgrade` 与公网 SDK 接口，被迫依赖 `x-internal: true` 代码生成与反向代理黑名单防穿透；Silo 继续坚持 AF_VSOCK Control（`2046`）与 Workload（`2048`）端口硬隔离。
6. **不绑定第三方深度定制 VMM Fork**：无论是 `CubeHypervisor`、CocoonStack CH fork 还是 `e2b-firecracker`，都不引入外部 fork 绑定供应链；坚持上游 Cloud Hypervisor 优先、仅在实测瓶颈确认时自行 vendor 极小可审计补丁集（见 **[2.5](#item-2-5)**）。
7. **不引入运行期 Feature Flag 爆炸**：避免像 E2B 那样用数十个动态开关控制核心生命周期状态机分支，造成状态组合爆炸、测试覆盖盲区与线上排障心智负担；Silo 保持显式、确定性的配置与契约。

---

## 5. 落地记录

<a id="landed-2-1"></a>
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

<a id="landed-2-2"></a>
### 2.2 Egress MITM PKI 持久化与重启接管连续性（已完成）

- **两级持久化 PKI（Root CA + 节点 Intermediate CA）**：
  - [internal/egress/tls.go](internal/egress/tls.go) 与 [internal/egress/manager.go](internal/egress/manager.go) 引入 `SigningAuthority`（`GenerateRootCA`、`IssueIntermediateCA`、`ParseSigningAuthority`、`NeedsIntermediateRenewal`）；MITM leaf 证书由节点 Intermediate CA 签发并在 TLS 握手时携带 `[leaf, intermediate]` 完整链；向 guest 注入的 `/run/sandbox-ca.pem` 固定为稳定 Root CA，保证 daemon 重启接管及 Intermediate CA 轮换不断链。
  - [internal/store/credential/store_linux.go](internal/store/credential/store_linux.go) 在节点私有 `<StateDir>/credentials/pki/`（目录 `0700`、证书与私钥均 `0600`，`O_NOFOLLOW` 防符号链接逃逸）持久化 PKI 材料，严格不入 SQLite、离线备份或 guest。
  - [internal/application/egress_pki.go](internal/application/egress_pki.go)、[internal/application/app.go](internal/application/app.go) 与 [internal/application/egress_callbacks.go](internal/application/egress_callbacks.go) 实现自管 PKI 初始化/到期自动轮换，以及外置离线 Root + 节点 Intermediate 加载（`--egress-root-ca`、`--egress-intermediate-cert`、`--egress-intermediate-key`）。
- **运维入口与基础镜像预埋**：
  - [cmd/silo/config.go](cmd/silo/config.go) 与 [cmd/silo/main.go](cmd/silo/main.go) 新增 `--mode export-egress-ca`（仅导出公开 Root CA PEM）与 `--mode rotate-egress-ca`（在不改动 Root CA 前提下轮换节点 Intermediate CA）。
  - [image/Dockerfile](image/Dockerfile) 与 [justfile](justfile) 新增 `EGRESS_ROOT_CA_PEM` / `egress_root_ca` 构建参数，支持将 Root CA 预埋进基础镜像系统信任库（`update-ca-certificates --fresh`），解决忽略 `SSL_CERT_FILE` 的二进制/运行时信任问题。
  - 契约文档同步更新：[internal/egress/README.md](internal/egress/README.md)、[docs/silo-control.md](docs/silo-control.md)。
- **测试与验证**：
  - [internal/egress/tls_test.go](internal/egress/tls_test.go)、[internal/store/credential/store_linux_test.go](internal/store/credential/store_linux_test.go)、[internal/application/egress_pki_test.go](internal/application/egress_pki_test.go)、[cmd/silo/config_test.go](cmd/silo/config_test.go) 与 [test/component/dataplane_proxy_socket_linux_test.go](test/component/dataplane_proxy_socket_linux_test.go) 覆盖 PKI 持久化、离线 Root 校验、损坏 fail-closed、Intermediate 轮换及 daemon 重启接管后存量 `proxy` VM 的 HTTPS MITM 连续性。

<a id="landed-2-3"></a>
### 2.3 Preview 签名密钥持久化与双密钥轮换窗口（已完成）

- **包边界收口（`internal/store/credential` + 领域归属）**：
  - 新增 [internal/store/credential](internal/store/credential/store_linux.go) 专注 `<StateDir>/credentials/` 文件型机密存储边界（提供按命名空间的 `ReadFile`/`WriteFile`/`CreateFile`/`DeleteFile`/`ListFiles` 安全私有文件原语，统一 `0700`/`0600`/`O_NOFOLLOW`/属主校验/原子写与 `fsync`，并管理 `sandboxes/` 与 `secrets/`）；`internal/store` 回归纯 SQLite + `writer.lock` + 离线备份白名单（仅导出 `credentials/sandboxes/`）。
  - Egress PKI 四文件布局收拢回 [internal/application/egress_pki.go](internal/application/egress_pki.go)，直接复用 `credential.Store` 通用原语。
- **零配置持久化与双密钥窗口**：
  - [internal/dataplane/preview_keys.go](internal/dataplane/preview_keys.go) 拥有 `PreviewKeySet` 及 `ReadPreviewKeys`/`EnsurePreviewKeys`/`RotatePreviewKeys`（均在 `credential.Store.WithLock` 下串行执行，首次创建走 `O_EXCL`），零配置自动生成 32 字节 HMAC 主密钥并原子落盘到节点私有 `<StateDir>/credentials/preview/keys.json`（不入 SQLite、离线备份或 guest）。
  - [internal/dataplane/service.go](internal/dataplane/service.go)、[internal/dataplane/preview.go](internal/dataplane/preview.go) 与 [internal/application/app.go](internal/application/app.go) 接入持久化密钥集：新签发 Preview URL 始终使用 `Current` 主密钥，验签同时接受 `Current` 与上一轮保留的 `Previous` 备份密钥，未通过仍统一返回 `404`。
- **离线轮换入口与契约文档**：
  - [internal/application/preview_keys.go](internal/application/preview_keys.go)、[cmd/silo/config.go](cmd/silo/config.go) 与 [cmd/silo/main.go](cmd/silo/main.go) 新增 `--mode rotate-preview-key`（持 `writer.lock` 生成新主密钥并将旧主密钥降级为 `Previous`；连续执行两次可立即彻底吊销旧密钥）。
  - 契约文档同步更新：[docs/architecture.md](docs/architecture.md)、[docs/silo-control.md](docs/silo-control.md)、[docs/engine-integration.md](docs/engine-integration.md)、[internal/store/README.md](internal/store/README.md)。
- **测试与验证**：
  - [internal/store/credential/store_linux_test.go](internal/store/credential/store_linux_test.go)、[internal/store/backup_linux_test.go](internal/store/backup_linux_test.go)、[internal/dataplane/preview_keys_test.go](internal/dataplane/preview_keys_test.go)、[test/component/api_data_test.go](test/component/api_data_test.go) 与 [cmd/silo/config_test.go](cmd/silo/config_test.go) 覆盖通用私有文件原语安全边界、离线备份排除、双密钥生成/轮换/吊销及 daemon 重启接管后 Preview URL 连续性。

<a id="landed-2-4"></a>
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

<a id="landed-2-5"></a>
### 2.5 Cloud Hypervisor 快照复用校验、页缓存优化与稀疏摘要（宿主侧已完成；上游 CH 持续跟进）

- **规范化稀疏摘要（`sparse-sha256-v1`）与双前缀兼容校验**：
  - 新增 [internal/fsutil/sparse_digest_linux.go](internal/fsutil/sparse_digest_linux.go) 实现单层流式 `DigestFileSparseV1` / `DigestFileSparseV1FD`（64 KiB 固定逻辑块 + `SEEK_DATA`/`SEEK_HOLE` O(1) 跳过空洞 + `isAllZero` 归零过滤实现文件系统布局无关等价性 + 显式 header/block/EOF 帧标记），并提供按前缀 fail-closed 分发的 `DigestFileBySchemeFD` / `VerifyFileDigest`（支持 `sha256:` 与 `sparse-sha256-v1:`，拒绝未知前缀）。
  - [internal/host/storage/storage.go](internal/host/storage/storage.go) 新增 `HashSnapshotTree` 供 [internal/sandbox/capture.go](internal/sandbox/capture.go) 快照封存使用（EROFS 镜像继续走 `HashTree` 保持标准 `sha256:`）；`VerifyFiles` 与 [internal/host/storage/restore_linux.go](internal/host/storage/restore_linux.go) 的 `inspectRestoreFile` 改为在已打开 `O_NOFOLLOW` 描述符上按前缀分发校验，无需升级 `SnapshotManifest.Format` 即兼容存量快照。
  - [internal/fsutil/fs_linux.go](internal/fsutil/fs_linux.go) 保持平铺 `DigestFile` / `DigestFileContext` 简洁实现，不重复维护两套稀疏扫描状态机。
- **封存冷页释放、Reflink 退化透出与 FIEMAP 观测**：
  - [internal/fsutil/fs_linux.go](internal/fsutil/fs_linux.go) 新增 `DropPageCache`（`POSIX_FADV_DONTNEED`）与 `CopyFileReflink`；[internal/host/storage/capture_publication_linux.go](internal/host/storage/capture_publication_linux.go) 在 `SealPublication` 的 `SyncTree`（`fsync`）之后对尚未发布的 `disk.raw` 与 `ch/memory-ranges` 释放冷页缓存，避免高频 `pause`/`checkpoint` 冲刷宿主机活跃 VM 页缓存。
  - 新增 [internal/fsutil/extent_linux.go](internal/fsutil/extent_linux.go) 提供 `InspectFileExtents`（`fstat` `st_blocks` + Linux `FS_IOC_FIEMAP` 统计 `FIEMAP_EXTENT_SHARED` 共享/独占块与占比，不支持 FIEMAP 时优雅降级）、`ProbeReflink`（1-page 已分配块 `FICLONE` 实测）与 `ProbeHardlink`。
  - [internal/host/storage/capture_linux.go](internal/host/storage/capture_linux.go) 新增 `MaterializeWithReport`，[internal/host/storage/restore_linux.go](internal/host/storage/restore_linux.go) 新增 `CopyFileReflink`；[internal/sandbox/capture.go](internal/sandbox/capture.go) 在移除临时 `rawDir` 后记录 `memory-ranges`/`disk.raw` 共享与独占块统计并在 reflink 退化时显式告警；[internal/sandbox/vm.go](internal/sandbox/vm.go) 与 [internal/sandbox/service.go](internal/sandbox/service.go) 通过 `cloneReflinkWarnOnce` 在克隆可写盘首次退化时发出告警。
- **`doctor` 存储布局与 Reflink 预检、部署文档同步**：
  - [cmd/silo/doctor.go](cmd/silo/doctor.go) 扩展 `checkStorage`：强制校验 `vms/` 与 `snapshots/` 位于同一文件系统/子卷并实测跨目录 `ProbeHardlink`，同时执行 `ProbeReflink` 报告 `reflink=supported` 或明确标注 `unsupported(degraded: ...)`。
  - 同步更新 [deploy/host/README.md](deploy/host/README.md) 的存储前置要求与 `doctor` 检查说明（已支持 Btrfs subvolume，推荐 XFS `reflink=1`/Btrfs）。
- **测试、Benchmark 与验证**：
  - 新增 [internal/fsutil/fs_linux_test.go](internal/fsutil/fs_linux_test.go) 与 [internal/host/storage/capture_linux_test.go](internal/host/storage/capture_linux_test.go)，扩展 [cmd/silo/doctor_test.go](cmd/silo/doctor_test.go)，覆盖 FS 布局无关稀疏摘要等价性、边界防碰撞、双前缀兼容、未知前缀拒绝、`DropPageCache`、Btrfs 真实 `FICLONE` + `FIEMAP` 全共享/部分 COW 写占比及 `doctor` 布局探测。
  - Btrfs + `i5-12400F` 实测 `BenchmarkDigestFile`（`sparse_sha256_v1` vs `flat_sha256`）：1 GiB 全空洞 `4.47 µs` vs `653 ms`（`146,135×`）、1 GiB / 16 MiB 数据 `11.1 ms` vs `678 ms`（`61.0×`）、512 MiB / 128 MiB 数据 `90.5 ms` vs `349 ms`（`3.85×`）、64 MiB 全稠密 `41.5 ms` vs `41.6 ms`（零回退）。
  - 验证通过：`golangci-lint fmt ./...`、`go vet ./...`、`golangci-lint run ./...`（0 issues）、`TMPDIR=/tmp go test -race ./... -count=1`。
- **后续保留项**：上游 `cloud-hypervisor` 主线（当前锁定 `v55.0` / `96bd3afd6d`）的新特性（如取消 COW `MADV_HUGEPAGE`、PR #9115 `guest_memory_delta`、`diff` 增量快照等）继续按需跟踪或在实测瓶颈确认后引入最小自管 vendor 补丁集。

<a id="landed-2-6"></a>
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

<a id="landed-2-7"></a>
### 2.7 快照 TTL 自动回收（Published Checkpoint 过期治理）（已完成）

- **Schema、DTO 与请求级 TTL 校验**：
  - [internal/migration/000000_baseline.up.sql](internal/migration/000000_baseline.up.sql) 为 `snapshots` 表新增 `expires_at TEXT NOT NULL DEFAULT ''`（仅存 SQLite，不写入只读 `manifest.json` 保持产物不可变性）；同步更新 [internal/sandbox/queries.sql](internal/sandbox/queries.sql) 并重新生成 `dbgen`。
  - [types/types.go](types/types.go) 在 `Checkpoint` 新增 `ExpiresAt *time.Time`（未设置时 JSON 省略），`Checkpoint` 与 `Build` 复用 `Command.TTLSeconds`（0 表示永不过期；[internal/sandbox/models.go](internal/sandbox/models.go) 校验非负且不超过 10 年防溢出）。
- **读路径即时失效、单调发布与引用保护回收**：
  - [internal/sandbox/models.go](internal/sandbox/models.go) 在 Go 侧解析 RFC3339Nano 时间戳执行精确瞬时比较（避免整秒 `'Z'` 与小数秒 `'.'` 字典序错判）；`paused` 沙箱重复发布未过期 checkpoint 遵循单调不缩短寿命策略（永不过期 > 更晚截止时间），已过期或未发布则按本次 `ttl_seconds` 重新计算。
  - [internal/sandbox/catalog.go](internal/sandbox/catalog.go) 与 [internal/sandbox/service.go](internal/sandbox/service.go) 在 `Checkpoints`、`GetCheckpoint` 与 `loadPublishedSnapshot`（覆盖 `Claim`/`Fork`/`Rollback`/`DeleteCheckpoint`）读路径即时过滤已过期快照。
  - [internal/sandbox/reconcile.go](internal/sandbox/reconcile.go) 在 `Service.Collect` 中纳入已过期 published 快照：通过原子 `retireExpiredSnapshot` 严格遵循 Tombstone-before-Delete——无引用时先标 `deleting` 再清理文件并释放租户存储配额，仍有 `paused` 沙箱或 `SnapshotPins` 引用时仅降级 `published=0` 保留文件待引用归零后自动回收，`dry-run` 仅报告无引用候选且不修改状态。
  - [internal/sandbox/warm_pool.go](internal/sandbox/warm_pool.go) 在 `MaintainWarmPool` 中自动淘汰已过期目标快照对应的 warm VM 且不再补池。
- **HTTP、SDK 与 `siloctl` 接入**：
  - [internal/api/http.go](internal/api/http.go)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go)、[sdk/client.go](sdk/client.go) 与 [cmd/siloctl/main.go](cmd/siloctl/main.go) 将 `Checkpoint` 签名统一对齐 `Renew`/`Fork`（接收 `types.Command` 并纳入幂等请求哈希），`siloctl checkpoint ID` 支持可选 `--request-file`。
  - 契约文档同步更新：[docs/sandbox-api.md](docs/sandbox-api.md)、[docs/sandbox-architecture.md](docs/sandbox-architecture.md)。
- **后续并发与批量边界加固**：
  - [internal/sandbox/service.go](internal/sandbox/service.go)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go)、[internal/sandbox/fork.go](internal/sandbox/fork.go) 与 [internal/sandbox/warm_pool.go](internal/sandbox/warm_pool.go) 新增 `loadAndPinPublishedSnapshot`（以及 `refillWarmTarget` 先加 pin 再读库），将 `SnapshotPins.Acquire` 前移至 SQLite 可见性校验之前并持至 `startClonedVM` 完成，彻底消除 `Claim`/`Rollback`/`Fork`/`MaintainWarmPool` 与并发过期 GC/`DeleteCheckpoint` 之间的 TOCTOU 删盘窗口；
  - [internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go) `paused` 沙箱发布 `Checkpoint` 改为直接基于 `WriteTx` 内已提交行投影返回，消除事务外二次读竞态；
  - [internal/sandbox/reconcile.go](internal/sandbox/reconcile.go) 将有引用过期快照的降级（`published=0`）计入 `batch` 预算并如实报告到 `Deferred`（若引用在事务前恰巧释放则直接推进清理）。
- **测试与验证**：
  - 新增 [internal/sandbox/models_test.go](internal/sandbox/models_test.go)、[test/component/snapshot_ttl_test.go](test/component/snapshot_ttl_test.go) 并扩展 [cmd/siloctl/main_test.go](cmd/siloctl/main_test.go)，覆盖 TTL 边界校验、幂等冲突、整秒/小数秒 RFC3339Nano 比较、读路径即时失效、`dry-run`/mutating GC 配额回收、`paused` 重复发布单调性与不断 `Resume`、Warm Pool 淘汰、`SnapshotPins` 先加 pin 防并发 GC（含 `Claim`/`Rollback`/`Fork`）、有引用过期快照 `batch` 上限与 `Deferred` 报告及 HTTP/CLI 线格式。

<a id="landed-2-10"></a>
### 2.10 `quarantined` 隔离对象管理面处置闭环与宿主配额回收（已完成）

- **宿主侧 PID 复用判定修复与隔离现场处置原语**：
  - [internal/host/ch/cloudhypervisor_process_linux.go](internal/host/ch/cloudhypervisor_process_linux.go) 修复 `process()` 遇到 `start != p.StartTime`（PID 复用）直接报永久错误导致误隔离与 GC 卡死的问题：先复核归属 cgroup scope 的 `cgroup.procs`，空/不存在即确定原 VMM 已退出并返回 `alive=false, nil`，仍非空时 fail-closed 返回 `StatusUncertain`。
  - [internal/host/types/types.go](internal/host/types/types.go) 新增 `QuarantineObservation` 与可选 `QuarantineBackend` 接口，[internal/host/ch/cloudhypervisor_quarantine_linux.go](internal/host/ch/cloudhypervisor_quarantine_linux.go) 实现基于归属 `<vmID>-*` cgroup scope 的 `InspectQuarantine` 与 `PurgeQuarantine`：`force=false` 发现任意存活进程即返 `ErrConflict` 拒绝清理，`force=true` 通过 `cgroup.kill`（降级逐 PID `SIGKILL`）终止并轮询确认 scope 清空后，再执行所有权受控的网络清理与空 cgroup 目录移除。
- **控制面孤儿泄漏修复与 `ManageQuarantine` 服务**：
  - [internal/sandbox/models.go](internal/sandbox/models.go)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go) 与 [internal/sandbox/reconcile.go](internal/sandbox/reconcile.go) 拆分 `vmRecordFromRow`，修复 `releaseLocked` 因损坏 `vms.network_policy` 吞错制造孤儿 VM 与 `Collect` 永久 `Deferred` 的缺陷。
  - [internal/sandbox/queries.sql](internal/sandbox/queries.sql)（及 `dbgen`）与 [internal/sandbox/quarantine.go](internal/sandbox/quarantine.go) 新增 `ListQuarantinedVMs`、`ListQuarantinedVMsBySandbox`、`DeleteQuarantinedVM`、`CountQuarantinedObjects` 及 `Service.ManageQuarantine`（覆盖 `list` / `inspect` / `purge`，包含 `state='deleting' AND quarantine_reason<>''` 卡死项与无 sandbox 关联的 `warm`/`build` 隔离 VM，遵循 `lifecycleLocks -> configLocks -> vmLocks` 锁序并允许在 `draining` 期间执行，清理后完整释放 `host_bytes`/`host_memory_mib`/`host_vcpus`/slot 与租户配额）。
- **管理 UDS、`NodeStatus` 与 `siloctl admin` 接入**：
  - [types/management.go](types/management.go)、[internal/application/management.go](internal/application/management.go)、[internal/api/management.go](internal/api/management.go)、[cmd/silo/main.go](cmd/silo/main.go)、[cmd/siloctl/admin_config.go](cmd/siloctl/admin_config.go) 与 [cmd/siloctl/admin.go](cmd/siloctl/admin.go) 新增 `ManagementActionQuarantine`（`list` / `inspect` / `purge`）、`NodeStatus` 隔离计数与 `siloctl admin quarantine {list|inspect|purge}`（支持 `--kind`/`--id` 或位置参数与 `--force`）。
  - 契约文档同步更新：[docs/silo-control.md](docs/silo-control.md)、[docs/engine-integration.md](docs/engine-integration.md)。
- **测试与验证**：
  - [internal/host/ch/cloudhypervisor_process_linux_test.go](internal/host/ch/cloudhypervisor_process_linux_test.go)、[test/component/sandbox_reconcile_test.go](test/component/sandbox_reconcile_test.go)、[test/component/api_management_test.go](test/component/api_management_test.go)、[cmd/siloctl/config_test.go](cmd/siloctl/config_test.go) 与 [cmd/siloctl/main_test.go](cmd/siloctl/main_test.go) 覆盖 PID 复用 cgroup 判死、损坏 `process.json` 现场诊断与 `force=false/true` 安全清理、损坏 `network_policy` 隔离/释放防泄漏、孤儿 `build` VM 配额回收、`draining` 期管理、UDS 协议校验与 `siloctl admin quarantine` CLI 路径。

<a id="landed-2-24"></a>
### 2.24 捕获与激活期 Guest Workload cgroup v2 Freezer（核心冻结/激活屏障已完成；`/etc/hosts` 与 `/dev/ptp0` 留待后续补丁）

> 设计与验收详见 [RFC 0004](docs/rfc/0004-guest-workload-cgroup-freezer.md)。

- **Guest 双兄弟子组、`SpawnBarrier` 与显式 `WorkloadLatch` 状态机**：
  - [guest/systemd/sandbox-agent.service](guest/systemd/sandbox-agent.service) 声明 `Delegate=yes`；新增 [guest/agent/src/freezer.rs](guest/agent/src/freezer.rs) 在 [guest/agent/src/main.rs](guest/agent/src/main.rs) 监听 vsock 前自举 cgroup v2，显式 `chmod 0755` 拆分 `agent/` 与 `workload/` 兄弟子组，迁移 agent 自身至 `agent/`，预打开 `O_CLOEXEC` 描述符并经 `inotify` 观测 `workload/cgroup.events`，同时回读内核 `workload/cgroup.freeze` 对齐重启后的初始内存状态。
  - [guest/agent/src/process.rs](guest/agent/src/process.rs) 与 [guest/agent/src/session.rs](guest/agent/src/session.rs) 在 `SpawnBarrier` 读锁保护下于 `pre_exec` 降权前向预打开 `workload/cgroup.procs` FD 写入 `b"0\n"`，确保 `exec`/`pty_open`/`session_create` 及其 `setsid()` 后台后代全部留在 `workload/` 且无法被 UID 1000 改写。
  - [guest/agent/src/system.rs](guest/agent/src/system.rs) 与 [guest/agent/src/server.rs](guest/agent/src/server.rs) 新增 Control `2046` `freeze` / `thaw`（带 `op_id`、`freeze_gen`、`retired_ops`、`abort`/`reclaim` 与独立 `manual_quiesced`）、扩展 `ping`（声明 `features: ["workload_freezer"]` 与冻结态）、`activate`（新增 `keep_frozen` 返回当前冻结态）、`prepare_template`（冻结后有界非阻塞排空存活 detached 进程管道再清日志环并 `syncfs`）以及 Workload `2048` `info`（增加 `frozen` 并在门控前拒绝控制面方法返回 `unauthorized`）。
- **快照清单特征、三态补偿、两阶段激活与两类 Fence 崩溃对账**：
  - [internal/store/snapshot/manifest.go](internal/store/snapshot/manifest.go) 新增 `GuestFeatures`（`"workload_freezer"`）；[internal/sandbox/resources.go](internal/sandbox/resources.go)、[internal/sandbox/vm.go](internal/sandbox/vm.go)、[internal/sandbox/boot_cache.go](internal/sandbox/boot_cache.go)、[internal/sandbox/claim.go](internal/sandbox/claim.go) 与 [internal/sandbox/reconcile_warm_pool.go](internal/sandbox/reconcile_warm_pool.go) 在恢复/暖池准入前强校验该特征，旧模板直接拒绝，旧 BootCache 与旧暖池自动淘汰重建。
  - [internal/host/guest/control.go](internal/host/guest/control.go)、[internal/host/guest/guest.go](internal/host/guest/guest.go) 与 [internal/host/guest/system.go](internal/host/guest/system.go) 新增 `Freeze`/`Thaw`/`SyncClock`，区分建连前失败与写后 `StatusUncertain`，`clock_sync` 改为 vsock 建连后现采时间戳，恢复期 `SystemAgent(..., restore=true)` 强制核验 `workload_freezer` 且 `frozen=true`，`Info` 强制要求 `active && !quiesced && !frozen`。
  - [internal/sandbox/capture.go](internal/sandbox/capture.go) 实现“先冻结后暂停”与 10s `detachedRecoveryContext` 三态补偿（`AbortFreeze` 失败或恢复期解冻不可确认即落硬围栏 `FenceReasonUncertainCapture`）。
  - [internal/sandbox/activation.go](internal/sandbox/activation.go)、[internal/sandbox/claim.go](internal/sandbox/claim.go)、[internal/sandbox/resume.go](internal/sandbox/resume.go)、[internal/sandbox/fork.go](internal/sandbox/fork.go) 与 [internal/sandbox/fork_branch.go](internal/sandbox/fork_branch.go) 落地两阶段激活（`prepareActivation` 在 `keep_frozen=true` 下完成 `reseed` / `clock_sync` / 身份与 Egress/Direct 绑定，Warm Claim 领用瞬间补做 `SyncClock`，批量 `Fork` 全分支过阶段 1 后才统一阶段 2 `releaseWorkload`）与暖池长时冻结驻留。
  - [internal/sandbox/settings.go](internal/sandbox/settings.go)、[internal/sandbox/queries.sql](internal/sandbox/queries.sql)（及 `dbgen`）、[internal/sandbox/reconcile_startup.go](internal/sandbox/reconcile_startup.go)、[internal/sandbox/configure.go](internal/sandbox/configure.go) 与 [internal/dataplane/admission.go](internal/dataplane/admission.go) / [internal/dataplane/binding_reconcile.go](internal/dataplane/binding_reconcile.go) 实现两类 `FenceReason`（可重入 `rebind_in_progress` vs 硬隔离 `capture_recovery_uncertain` / `configure_failed`），崩溃残留 `Paused` VM 在启动对账中先断网再 `Unpause` 并交由可幂等重入的 `Rebind` 完成 `Thaw(reclaim=true)` 收敛。
  - 契约文档同步更新：[protocol/README.md](protocol/README.md)、[guest/README.md](guest/README.md)、[docs/engine-integration.md](docs/engine-integration.md)。
- **测试与验证**：
  - Rust 单测与真实内核 rootless cgroup v2 测试：[guest/agent/tests/agent.rs](guest/agent/tests/agent.rs)、[guest/agent/tests/cgroup_v2.rs](guest/agent/tests/cgroup_v2.rs)（`systemd-run --user --scope -p Delegate=yes`）。
  - Go 单元、组件与集成测试：[internal/store/snapshot/snapshot_test.go](internal/store/snapshot/snapshot_test.go)、[internal/host/guest/guest_test.go](internal/host/guest/guest_test.go)、[internal/host/guest/system_test.go](internal/host/guest/system_test.go)、[test/fake/guest.go](test/fake/guest.go)、[test/component/workload_freezer_test.go](test/component/workload_freezer_test.go)、[test/integration/transport_test.go](test/integration/transport_test.go)。
  - 真实 KVM + Cloud Hypervisor E2E：[test/e2e/guestimage/kvm_cow_test.go](test/e2e/guestimage/kvm_cow_test.go)（`just e2e-guest-image`，双布局全通过，8.42s）与 [test/e2e/runtime/lifecycle_test.go](test/e2e/runtime/lifecycle_test.go) / [test/e2e/runtime/provisioning_test.go](test/e2e/runtime/provisioning_test.go)（`just e2e-runtime`，5 组场景全通过，119.99s）。
- **后续保留项**：`/etc/hosts` 就地刷新（保留 inode 防截断）、客体 `/dev/ptp0` 周期时钟漂移平滑校偏，以及 CH `guest_reset_shutdown` 评估。

<a id="landed-2-34"></a>
### 2.34 幂等键在 `Uncertain` 结果下防误删与结构化 `Should-Retry` 重试契约（已完成）

- **幂等状态机与零副作用边界加固**：
  - [internal/migration/000000_baseline.up.sql](internal/migration/000000_baseline.up.sql) 与 [internal/sandbox/queries.sql](internal/sandbox/queries.sql)（及 `dbgen`）为 `idempotency_keys.status` 新增 `outcome_unknown` 终态，新增 `MarkIdempotencyKeyOutcomeUnknown`、`MarkInFlightIdempotencyKeysOutcomeUnknown` 与 `MarkOverdueInFlightIdempotencyKeysOutcomeUnknown`，`DeleteIdempotencyKey` 约束仅删 `in_flight` 行，`PurgeOldIdempotencyKeys` 覆盖到期 `completed` 与 `outcome_unknown` 记录；[internal/sandbox/reconcile.go](internal/sandbox/reconcile.go) 在启动对账时将崩溃遗留的 `in_flight` 键、在运行期 `Collect` 与 `acquireIdempotencyKey` 中将超预期完成时间（15m）的 `in_flight` 键转为 `outcome_unknown` 而非直接删除。
  - [internal/sandbox/idempotency.go](internal/sandbox/idempotency.go) 与 [internal/sandbox/errors.go](internal/sandbox/errors.go) 新增 `idemGuard`、`ErrIdempotencyInFlight` 与 `ErrIdempotencyOutcomeUnknown`：仅在未越过副作用边界（`!guard.mutated`）、非 `StatusUncertain` 且属于明确零副作用前置错误时删除幂等键；其余失败、panic 与完成写库异常一律转为 `outcome_unknown` 保留占位（若越过副作用边界后出现可重试类错误则同步提升为 `StatusUncertain`）。
  - 缩窄 `idemLocks` 持锁区间至状态检查/切换事务，避免并发同键请求阻塞在长耗时 `work` 后；并发同键即时返回 `ErrIdempotencyInFlight`（`409` + `Should-Retry: true`），重放 `outcome_unknown` 返回 `503 result_unknown` + `Should-Retry: false`。
  - 全部写操作（[internal/sandbox/service.go](internal/sandbox/service.go)、[internal/sandbox/lifecycle.go](internal/sandbox/lifecycle.go)、[internal/sandbox/fork.go](internal/sandbox/fork.go)、[internal/sandbox/build.go](internal/sandbox/build.go)、[internal/sandbox/capture.go](internal/sandbox/capture.go)）接入 `guard.MarkMutated()` 副作用边界标记；[internal/sandbox/settings.go](internal/sandbox/settings.go) 与 [internal/sandbox/idempotency.go](internal/sandbox/idempotency.go) 将解析后的隐式默认配置（`Policy.Mode` / `TTLSeconds` / `OnExpire` / `Count` 及 `Fork` 继承的源沙箱策略）纳入请求指纹。
- **三态 `Should-Retry` 响应头与 SDK 契约**：
  - [types/errors.go](types/errors.go) 新增 `HeaderShouldRetry`（`Should-Retry`）与 `CodeUnavailable`（`temporarily_unavailable`）；[internal/api/error.go](internal/api/error.go) 将 `errs.IsTemporary` 独立映射为 `503 temporarily_unavailable` + `Should-Retry: true` + `Retry-After: 1`，将 `errs.IsUncertain` 与 `ErrIdempotencyOutcomeUnknown` 映射为 `503 result_unknown` + `Should-Retry: false`，未分类 `500 internal` 省略重试头，并在 `recoverPanic` / `internalFailure` 清除已写入的 `Should-Retry` 与 `Retry-After` 头。
  - [sdk/client.go](sdk/client.go) 在 `sdk.APIError` 中解析并暴露三态 `ShouldRetry *bool` 与 `RetryAfter`；同步更新 [docs/sandbox-api.md](docs/sandbox-api.md)。
- **测试与验证**：
  - 新增 [internal/sandbox/idempotency_test.go](internal/sandbox/idempotency_test.go) 与 [test/component/idempotency_retry_test.go](test/component/idempotency_retry_test.go)，扩展 [internal/api/error_test.go](internal/api/error_test.go) 与 [sdk/client_test.go](sdk/client_test.go)，覆盖零副作用删键、`Uncertain`/越界失败/panic/重启遗留转 `outcome_unknown`、并发 `in_flight` `409 + Should-Retry: true`、三态 `Should-Retry` 与 panic 头部清理、隐式默认值与 `Fork` 继承策略指纹变更冲突检测。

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
