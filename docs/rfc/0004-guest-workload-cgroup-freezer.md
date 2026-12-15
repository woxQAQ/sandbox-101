# RFC 0004 — 捕获与激活期 Guest Workload cgroup v2 Freezer

- **状态**：Implemented（已按架构评审结论全量落地）
- **基线提交**：`58fa95e2`
- **范围**：
  - Guest 服务与代理：`guest/systemd/sandbox-agent.service`、`guest/agent/src/{lib,main,system,server,process,session}.rs`、`guest/README.md`
  - 线缆协议与快照清单：`protocol/README.md`（零二进制帧格式变更）、`internal/store/snapshot/manifest.go`（新增 `guest_features`）
  - 宿主契约与控制面：`internal/host/guest.go`、`internal/host/guest/{guest,system}.go`、`internal/sandbox/{sandbox,settings,capture,activation,claim,resume,fork_branch,build,boot_cache,reconcile_warm_pool,reconcile_startup,configure}.go`
  - 测试替身与套件：`test/fake/guest.go`、`test/component/`、`test/e2e/{guestimage,runtime}/`
- **关联决策**：沿用 [RFC 0002](0002-clarify-domain-model.md) 的不可变 `Snapshot` 与四类持久引用模型、[Protocol](../../protocol/README.md) 的 `sandbox-v1` 双门户协议，以及 [Guest 契约](../../guest/README.md) 的单静态 musl `sandbox-agent` 模型；收敛 [WORKAROUND.md §2.24](../../WORKAROUND.md#item-2-24) 中的工作负载冻结/解冻屏障。
- **核心决策摘要**：
  1. **Guest 双兄弟子组与启动期内核对账**：`sandbox-agent.service` 开启 `Delegate=yes`，`sandbox-agent` 启动期自拆 `agent/` 与 `workload/`，并回读内核 `workload/cgroup.freeze` 对齐初始内存态（防 `Restart=on-failure` 状态失步）；子进程在 `SpawnBarrier` 保护下于 `pre_exec` 降权前向预打开 `cgroup.procs` FD 写入 `b"0\n"` 归组。
  2. **带操作所有权的显式 `WorkloadLatch` 状态机**：以显式枚举 `Running | Freezing | Frozen | Thawing | Failed` 独立于手工 `manual_quiesced` 维护执行权，绑定宿主 `op_id`、`freeze_gen` 与有界 `retired_ops` 环，同时防御迟到 `Thaw` 与迟到 `Freeze`，实现同操作幂等重试。
  3. **三态结果故障恢复与两类 Fence 区分**：严禁将 `Freeze`/`Thaw` 超时视为“客体已回滚”；未知结果统一走脱离请求取消但带独立硬超时的有界补偿（`AbortFreeze`），无法确认恢复即转入硬围栏。在 `sandbox.Settings.FenceReason` 中区分可自动续跑的过渡围栏（`rebind_in_progress`）与必须保持隔离的不确定故障围栏，确保多次崩溃重启仍可确定性收敛且不破坏现有 fence 隔离语义。
  4. **两阶段激活（`prepareActivation` / `releaseWorkload`）与两阶段批量 `Fork` 屏障**：将身份/网络/出网准备与工作负载解冻解耦；多分支 `Fork` 必须在全部分支完成 `prepareActivation` 且确认 `frozen == true` 后才进入批量 `releaseWorkload`。
  5. **快照清单显式记录 `guest_features: ["workload_freezer"]`**：新捕获强制要求 freezer，恢复前与暖池准入前静态核验 `manifest.json` 并在恢复后动态核验 `frozen == true`，自动淘汰旧 `BootCache` 与旧 `Warm VM`，不混用 VMM 物理 `Compatibility()`。

---

## 1. 背景与问题诊断

当前 Silo 的快照捕获（`Pause`、运行态 `Checkpoint`、运行态 `Fork`、`CreateTemplate`、`BootCache` 构建）与克隆恢复（`Resume`、`Claim`、`Fork`、暖池补池）仅在宿主机 VMM 层通过 Cloud Hypervisor 的 `vm.pause` / `vm.snapshot` / `vm.restore` / `vm.resume` 启停整台虚机，客体内部**没有区分控制代理（`sandbox-agent`）与租户工作负载进程树**。这在捕获与恢复边界留下了 4 个可观测的生命周期缺口：

1. **恢复/分叉 `Unpause` 早于 `Control 2046` 初始化的调度抢跑窗口**：
   - 在 [`internal/host/ch/execution_linux.go`](../../internal/host/ch/execution_linux.go) 的 `restoreVM` 中，VMM 加载 COW 内存并核验 `/proc/PID/maps` 后必须先执行 `Unpause`（`vm.resume`），宿主机才能通过 `AF_VSOCK` 连接客体内的 `sandbox-agent:2046`。
   - 但 `Unpause` 放开 vCPU 的同一瞬间，快照中存活的租户进程（`exec(detach=true)` 后台任务、`session_create` 持久 shell、模板 `warmup` 驻留服务、或在途前景命令）会与 `sandbox-agent` **同时恢复内核调度**，早于 [`SystemAgent(..., restore=true)`](../../internal/host/guest/system.go) 的 `reseed` / `clock_sync` 与 [`activateVM`](../../internal/sandbox/activation.go) 的 `activate` 完成：
     - **克隆熵池重放风险**：Cloud Hypervisor 虽提供 ACPI `VMGenID`（客体内核已启用 `CONFIG_VMGENID=y`），但 ACPI SCI 通知在客体 `kacpi_notify_wq` 工作队列中异步执行；在 `add_vmfork_randomness()` 或宿主 `Control 2046` `reseed`（`RNDADDENTROPY` + `RNDRESEEDCRNG`）更新内核 CRNG 与 Linux 6.18 vDSO `vdso_rng_data->generation` 之前，抢先被调度的多分支用户态线程可能从新发起的 vDSO `getrandom` 或 `/dev/urandom` 调用中读出相同随机序列。
     - **陈旧墙钟与跳变**：休眠后唤醒的业务线程在 `clock_sync` 执行 `clock_settime(CLOCK_REALTIME)` 前会观测到捕获时刻的旧墙钟，随后经历大跨度跳变；此外 [`system.go:106`](../../internal/host/guest/system.go) 当前在 `dialControl` 重试循环**之前**采样 `time.Now()`，高并发 32 分支 `Fork` 下的建连退避抖动会直接折算成客体时钟初值偏差。
     - **旧身份泄漏**：`Fork` 或 `Claim`（`reset_identity=true`）在 `activate` 完成前，存量后台进程发起的新内核/文件查询仍会读到源沙箱或构建 VM 的 `uname` hostname、`/etc/hostname` 与 `/etc/machine-id`。
2. **激活期 `Activate` 早于宿主出网通路就绪的瞬时断网窗口**：
   - [`internal/sandbox/activation.go:77-114`](../../internal/sandbox/activation.go) 当前按 `NIC off → Direct Policy → Guest Activate → Host Egress Bind → Direct NIC on` 顺序执行。
   - 若业务进程在 Step 3 之前或 Step 3 返回瞬间已处于可运行态，在 Step 3 → Step 4 之间连接 `127.0.0.1:3128/1080` 会因宿主侧 `egress.Bind` 尚未完成而被拒绝；在 `direct` 模式下于 Step 3 → Step 5 之间发包会遭遇宿主 TAP 链路仍为 `DOWN`。
3. **暖池（`Warm VM`）待命期的后台进程空转与 COW 页缓存污染**：
   - [`MaintainWarmPool`](../../internal/sandbox/reconcile_warm_pool.go) 通过 `startClonedVM` 预先拉起未绑定租户的 `Warm VM`。若模板包含 `warmup` 启动的后台守护进程（见 [`protocol/README.md:83`](../../protocol/README.md)），该进程会在未注入租户身份、环境变量与网络策略的状态下在暖池中持续空转，既消耗空闲 CPU，又不断写脏私有内存页，破坏 `CopyOnWrite` 页共享。
4. **模板构建 `prepare_template` 中 `syncfs(/)` 与日志清理后的后台写入窗口**：
   - [`guest/agent/src/system.rs:76-121`](../../guest/agent/src/system.rs) 的 `prepare_template` 在保留后台驻留进程运行的情况下清空进程日志环并执行 `syncfs(/)`，随后返回宿主机再发起 `captureVM`；在 `s.logs.clear()` / `syncfs(/)` 与 `vm.pause` 之间，后台进程仍可继续输出旧日志或写入半截脏文件。

### 1.1 目标

1. 在客体内通过 **Linux cgroup v2 核心 Freezer（`cgroup.freeze` / `cgroup.events`）** 将宿主机对 **VMM 物理执行态** 的控制与对 **租户工作负载调度权** 的控制拆分为两个正交原语。
2. 建立带操作身份（`op_id`）与单调代次（`freeze_gen`）的 **`SpawnBarrier` + `WorkloadLatch`**，彻底消除 `sandbox-agent` 派生子进程死锁、迟到 `Freeze`/`Thaw` 串扰与代理异常重启失步。
3. 将激活拆分为 **`prepareActivation`（身份/网络/出网准备）** 与 **`releaseWorkload`（受控解冻放行）** 两阶段，支持多分支 `Fork` 批次准备屏障与暖池 `Warm VM` 全程冻结驻留。
4. 建立针对 **RPC 超时/未知结果** 与 **Daemon 连续崩溃重启** 的 fail-closed 确定性收敛机制，保持 `sandbox-v1` 二进制帧编码、`/v1` 公开 HTTP API 与 SQLite 表结构零破坏性变更。

### 1.2 一致性等级与保证边界（Consistency Tiers）

为避免实施与测试对 cgroup freezer 做出超出内核机制的假设，明确划分四层一致性边界：

| 层次 | 机制 | 精确保证范围 | **不**包含的内容 |
|---|---|---|---|
| **1. VMM 物理一致性** | Cloud Hypervisor `vm.pause` + `vm.snapshot` + `disk.raw` reflink | 整机 vCPU、RAM 页缓存与 `virtio-blk` 处于同一物理暂停切面（含位于 `agent/` cgroup 内正在写临时文件的在途 `fs_write`） | 应用层事务提交边界、外部远端服务状态 |
| **2. 工作负载调度屏障** | `workload/cgroup.freeze` + `SpawnBarrier` | `vm.pause` 前所有 `workload/` 进程树进入内核 `JOBCTL_TRAP_FREEZE` 且无 `sandbox-agent` 发起的未完成 `cmd.spawn()` 握手；恢复后直至宿主显式 `releaseWorkload` 前不执行任何后续用户态指令 | 不阻止租户进程自身在冻结前已进入 `fork()` 子路径（父子一并被内核安全冻结）；不排空已在 `agent/` cgroup 获准运行的 `fs_read`/`fs_write` 流；管道到 agent 日志环的搬运在普通捕获中仅为 best-effort（未读字节保存在快照内核管道缓冲区中不丢失） |
| **3. 模板构建静止度** | `prepare_template` | 额外要求 `in_flight == 0` 且 `sessions == 0`；先完成 `workload/` 冻结，再有界排空驻留进程管道残余字节后清空日志环并执行 `syncfs(/)` | 驻留后台进程内存自身已持有的环境变量与历史内存状态（延续 [`protocol/README.md:83`](../../protocol/README.md) 契约） |
| **4. 解冻后内核可见性** | `reseed` + `clock_sync` + `activate` 后再 `thaw` | **解冻之后新发起的内核与文件系统查询**（`getrandom` / `/dev/urandom`、`CLOCK_REALTIME`、`uname`、重新打开 `/etc/machine-id` 或 `/etc/hostname`、新建出网连接）立即观察到更新后的状态 | 冻结前应用已读入寄存器/用户态缓冲区的旧值、已有进程的 `environ` 内存块、纯用户态 PRNG 内部状态（如 Python `random` / Node `Math.random`） |

### 1.3 非目标（Non-Goals）

- **不引入第二个客体守护进程或替换 `systemd`**：继续保持 `sandbox-init → systemd → sandbox-agent` 引导链与单静态 musl 代理契约。
- **不冻结客体系统级 `systemd` 服务（PID 1、`systemd-journald` 等）**：`sandbox-agent.service` 配置了 `StandardOutput=journal` / `StandardError=journal`；冻结 `systemd-journald` 会导致代理日志写阻塞自锁。本提案的冻结域严格限定为经 `sandbox-agent` 派生的全部进程树。
- **不在本 RFC 内耦合 `/etc/hosts` 就地重写**：`/etc/hosts` 在 OverlayFS 上的 copy-up、inode 保留以及 `upper.raw` 满盘（`ENOSPC`）时的防截断损毁有独立的存储边界与回归需求，待本 RFC 冻结屏障稳定后作为独立小补丁落地。
- **不在本 RFC 引入 `/dev/ptp0` 周期平滑校钟、`FIFREEZE` 纯磁盘快照或失联客体冷启救援策略**：分别归属 [WORKAROUND.md](../../WORKAROUND.md) §2.24 尾项、§2.33 与 §2.36。

---

## 2. 总体架构与核心不变量

```mermaid
sequenceDiagram
    autonumber
    participant S as Silo Control Plane (internal/sandbox)
    participant CH as Cloud Hypervisor (internal/host/ch)
    participant GA as sandbox-agent (agent/ cgroup)
    participant WL as Tenant Processes (workload/ cgroup)

    Note over S,WL: 阶段一：捕获（op_id = plan.opID）
    S->>GA: Control 2046: freeze {op_id}
    GA->>GA: 校验 op_id 未退役，切换 Freezing，获取独占 SpawnBarrier
    GA->>WL: 写 workload/cgroup.freeze = 1，inotify 等待 frozen 1
    GA-->>S: {frozen: true, op_id, freeze_gen: G}
    S->>CH: vm.pause + vm.snapshot + reflink disk.raw
    alt ResumeAfter == true（在线 Checkpoint / 运行中 Fork）
        S->>CH: vm.resume (Unpause)
        S->>GA: Control 2046: thaw {op_id, freeze_gen: G}
        GA->>WL: 核对 (op_id, G)，写 cgroup.freeze = 0，等待 frozen 0 -> Running
        GA-->>S: {frozen: false, freeze_gen: G}
    end
    S->>S: 写入 manifest.json (guest_features: ["workload_freezer"]) 并发布

    Note over S,WL: 阶段二：克隆恢复与暖池驻留（startClonedVM）
    S->>S: 恢复前静态核验 manifest.guest_features 含 workload_freezer
    S->>CH: vm.restore (COW) + verifyCOWMappings + Unpause
    S->>GA: Control 2046: ping（动态核验 frozen == true）-> reseed -> clock_sync
    Note over S,WL: 若为 Warm VM：核验 frozen == true 后才标为 running 进池，驻留全程维持冻结

    Note over S,WL: 阶段三：两阶段激活（prepareActivation -> [Fork 批次屏障] -> releaseWorkload）
    S->>CH: prepareActivation: NIC off -> Direct Policy
    S->>GA: prepareActivation: (Warm 补 SyncClock) -> activate {..., keep_frozen: true}
    GA-->>S: {sandbox_id, network, identity_reset, frozen: true, op_id, freeze_gen: G}
    S->>S: prepareActivation: bindVMEgress + (Direct) SetNetworkEnabled(true)
    Note over S: 单实例直接推进；多分支 Fork 须等待全部 N 分支完成 prepareActivation！
    S->>GA: releaseWorkload: thaw {op_id, freeze_gen: G} + Workload 2048 info {}
    GA->>WL: 核对 (op_id, G)，写 cgroup.freeze = 0，等待 frozen 0 -> Running
```

### 三条核心系统不变量

1. **双子组隔离与代理重启对齐不变量**：`sandbox-agent` 自身（含全部 Tokio 工作线程与 `fs_*` 阻塞池线程）终身位于 `<unit_cgroup>/agent`，所有由 `sandbox-agent` 派生的租户进程终身位于兄弟节点 `<unit_cgroup>/workload`，父节点无内部进程；若 `sandbox-agent` 进程异常重启，启动期必先回读内核 `workload/cgroup.freeze` 将内存状态对齐为 `Frozen`（fail-closed），绝不静默放行已被内核冻结的工作负载。
2. **捕获静止与清单强认证不变量**：所有新生成的 `Snapshot` 在 `vm.pause` 前必须经 `freeze {op_id}` 确认 `workload/cgroup.events` 处于 `frozen 1` 且不存在由 `sandbox-agent` 发起、仍处于同步 `cmd.spawn()` 握手阶段的子进程，并在受 `ManifestSha256` 保护的 `manifest.json` 中记录 `guest_features: ["workload_freezer"]`；不满足该特征的构建或捕获一律拒绝发布。
3. **前置就绪后放行不变量**：对所有从快照恢复的实例（`Resume`、`Clone`/`Warm Claim`、`Fork` 分支），在该实例自身——以及同批 `Fork` 的全部分支——完成 `reseed`、`clock_sync`、`activate`、宿主 `egress.Bind` 与 Direct 网卡启用并经校验 `frozen == true` 之前，宿主**绝不调用 `releaseWorkload` 解冻**；准备阶段（`prepareActivation`）失败销毁的候选实例保证零工作负载解冻。一旦宿主发出 `thaw` 请求，后续任何失败（如 `thaw` 响应未知、解冻后 `Info` 失败或最终 SQLite 提交失败）均按“工作负载可能已执行并产生外部副作用”执行标准销毁或硬围栏流程。

---

## 3. Guest 侧设计：cgroup v2 拓扑、`SpawnBarrier` 与 `WorkloadLatch`

### 3.1 `systemd` 委托、双兄弟子组与代理重启对齐

客体内核（[`image/boot/kernel-version`](../../image/boot/kernel-version) `6.18.37`，[`image/kernel.config`](../../image/kernel.config) 已内建 `CONFIG_CGROUPS=y`、`CONFIG_CGROUP_PIDS=y`、`CONFIG_MEMCG=y`、`CONFIG_INOTIFY_USER=y`、`CONFIG_EPOLL=y`）原生提供核心 cgroup v2 freezer（`cgroup.freeze` 与 `cgroup.events`，无需旧版 v1 `CONFIG_CGROUP_FREEZER`，亦无需修改 `cgroup.subtree_control`）。

为兼容当前客体基础镜像 Debian Bookworm（`systemd 252`，早于 `systemd 254` 的 `DelegateSubgroup=`），在 [`guest/systemd/sandbox-agent.service`](../../guest/systemd/sandbox-agent.service) 的 `[Service]` 段新增 `Delegate=yes`。`sandbox-agent`（以 `root` 启动）在绑定 `AF_VSOCK` 监听器**之前**完成 cgroup v2 自举与状态对齐：

1. 读取 `/proc/self/cgroup` 解析当前 `0::<rel_path>`（若代理因 `Restart=on-failure` 重启且此前已位于 `.../agent` 子目录，自动向上归一到 `<unit_cgroup>` 父目录；支持 `--cgroup-root` 显式覆盖），通过 `statfs` 校验魔数 `CGROUP2_SUPER_MAGIC`（`0x63677270`）。
2. 幂等创建 `0755`（`root:root`）兄弟子目录 `<unit_cgroup>/agent` 与 `<unit_cgroup>/workload`，向 `agent/cgroup.procs` 写入 `b"0\n"` 将自身全部线程迁入 `agent/`。父目录无内部进程，满足 cgroup v2 **No Internal Processes Rule**，并完整继承 `sandbox-agent.service` 顶层的 `TasksMax=1024`，同时使用 `KillMode=process` 确保代理 `Restart=on-failure` 重启时保留冻结中的 `workload/` 进程树与 `cgroup.freeze == 1`。
3. 预打开并持有 `O_CLOEXEC` 描述符：`procs_fd`（`workload/cgroup.procs`, `O_WRONLY`）、`freeze_fd`（`workload/cgroup.freeze`, `O_RDWR`）、`events_fd`（`workload/cgroup.events`, `O_RDONLY`）以及监听 `workload/cgroup.events` `IN_MODIFY` 的 `inotify` `AsyncFd`。
4. **回读内核真实冻结态（防 `Restart=on-failure` 脑裂）**：
   - 读取 `workload/cgroup.freeze` 当前值：
   - 若为 `"1"`：说明 `sandbox-agent` 在冻结期间重启！在有界超时（`5s`）内等待 `cgroup.events` 确认 `frozen 1`：确认成功则将 `WorkloadLatch` 初始化为 **`Frozen { op_id: "agent-restart-recovered", freeze_gen: 1 }`**（阻塞全部 Workload `2048` 业务请求，直至宿主通过 `Rebind`/`Thaw(reclaim=true)` 显式接管）；若 `5s` 内未达 `frozen 1` 则初始化为 `Failed`。
   - 若为 `"0"`：确认 `cgroup.events` 为 `frozen 0`，初始化为 `Running`。
5. 生产二进制自举任何一步失败立即非零退出（fail-closed）。进程内单元测试与 `unix_fixture` 通过 `Config.workload_cgroup: Option<PathBuf>` 支持传入临时模拟目录或 `None`。

#### 内核层级冻结的三项安全性质

- **防逃逸与 O(1) 防目录泛洪**：租户进程以 `uid=1000, gid=1000` 及 `PR_SET_NO_NEW_PRIVS=1` 运行，无权写 `root:root 0644` 的 `cgroup.procs` 或 `cgroup.freeze`（顺带收口 `setsid()` 脱离进程组的后台后代）；写顶层 `workload/cgroup.freeze` 为 O(1) 操作，不受客体内创建大量嵌套子组影响。
- **自动保留客体自冻嵌套子组**：Linux cgroup v2 在内核维护层级有效冻结计数 `e_freeze`。若客体内嵌套容器将 `workload/sub/cgroup.freeze` 置为 `1`，对顶层 `workload/cgroup.freeze` 写 `1` 再写 `0` 后，顶层 `workload/cgroup.events` 恢复 `frozen 0`，而 `workload/sub/cgroup.events` 原生保持 `frozen 1`。
- **冻结期断连 `SIGKILL` 不挂死**：Linux cgroup v2 `JOBCTL_TRAP_FREEZE` 允许 `SIGKILL` 立即唤醒并终结冻结任务，因此克隆恢复后被 `virtio-vsock` 复位的旧连接前景任务在执行 `libc::kill(-pid, SIGKILL)` + `child.wait().await` 时不会阻塞。

### 3.2 `SpawnBarrier` 与异步信号安全 `pre_exec` 归组

**死锁根因**：Rust `Command::spawn()` 在注册了 `pre_exec` 时采用 `fork()` + 内部 `FD_CLOEXEC` 错误管道实现；父进程（`sandbox-agent` 仅有的 2 个 Tokio 工作线程之一）在 `fork()` 后同步阻塞于 `read(err_pipe)` 直至子进程完成 `execve()`。若子进程在 `pre_exec` 中进入已冻结（或正被并发冻结）的 `workload/cgroup.procs`，子进程会在 `write()` 返回用户态、**尚未执行 `execve()` 关闭管道写端前**即被挂入 `JOBCTL_TRAP_FREEZE`，导致父进程 Tokio 工作线程永久死锁。

引入读写屏障 **`SpawnBarrier`** 统一保护 [`process::execute`](../../guest/agent/src/process.rs) 与 [`session::dispatch("session_create")`](../../guest/agent/src/session.rs)：

1. **派生路径（微秒级共享读锁）**：
   - 获取 `SpawnBarrier` 共享读门闩，核验 `!agent.is_workload_gated()`（即 `!manual_quiesced && matches!(latch.state, WorkloadState::Running)`）；若不满足，立即释放读锁并返回 `ErrorCode::Quiesced`。
   - 在 `setsid` 与 `setgroups`/`setgid`/`setuid` 降权**之前**（此时子进程仍为 `euid == 0`），作为首条 `pre_exec` 执行单次 2 字节异步信号安全写入：
     ```rust
     if libc::write(workload_procs_fd, b"0\n".as_ptr().cast(), 2) != 2 {
         return Err(std::io::Error::last_os_error());
     }
     ```
   - `cmd.spawn()` 返回（子进程已完成 `execve()` 并关闭错误管道）后立即释放 `SpawnBarrier` 读锁。
2. **冻结路径（独占写锁排空）**：
   - 先将 `WorkloadLatch` 切为 `Freezing`（使 `is_workload_gated()` 立即为 `true`，新派生请求直接失败返回而不排队），再在 `5s` 超时内获取 `SpawnBarrier` 独占写锁，确保所有已进入 `fork()` 的代理子进程均已完成 `execve()`，随后才写 `workload/cgroup.freeze = 1`。

### 3.3 带操作所有权的 `WorkloadLatch` 状态机

将手工准入闸门 `manual_quiesced: AtomicBool`（仅由 `quiesce` / `prepare_template` 置 `true`，仅由 `activate` 清 `false`）与冻结状态机 `WorkloadLatch` 完全解耦：

```mermaid
stateDiagram-v2
    [*] --> Running: 启动回读 cgroup.freeze == 0
    [*] --> Frozen: 启动回读 cgroup.freeze == 1 (reclaimable)

    Running --> Freezing: freeze(op_id) [op_id 未退役]
    Freezing --> Frozen: cgroup.events 确认 frozen 1 (分配 freeze_gen)
    Freezing --> Running: 超时但回写 0 并确认 frozen 0 成功
    Freezing --> Failed: 超时且回写/确认 frozen 0 失败

    Frozen --> Frozen: 同 op_id 重复 freeze（幂等返回原 freeze_gen）
    Frozen --> Thawing: thaw(op_id, freeze_gen) 或 thaw(abort=true, op_id) 或 thaw(reclaim=true, freeze_gen)
    Thawing --> Running: cgroup.events 确认 frozen 0（op_id 记入 retired_ops）
    Thawing --> Failed: 写 0 或等待 frozen 0 超时

    Failed --> Thawing: thaw(reclaim=true) 重新驱动解冻
```

```rust
pub enum WorkloadState {
    Running,
    Freezing { op_id: String, next_gen: u64 },
    Frozen { op_id: String, freeze_gen: u64 },
    Thawing { op_id: String, freeze_gen: u64 },
    Failed { op_id: String, last_gen: u64 },
}

pub struct WorkloadLatch {
    pub state: WorkloadState,
    pub last_gen: u64,
    /// 最近已完成解冻或被宿主显式中止的 op_id 有界环（容量 64），阻止网络延迟迟到的旧 freeze 重新冰封已恢复实例。
    pub retired_ops: VecDeque<String>,
}
```

精确状态转换与防串扰规则：

| 请求 | 当前状态与条件 | 行为与返回 |
|---|---|---|
| `freeze {op_id}` | `op_id ∈ retired_ops` | **拒绝迟到请求**：不触碰 `cgroup.freeze`，返回 `error_code: "conflict"`（防止已超时并被宿主 `AbortFreeze` 撤销的旧请求晚到后重新冻结沙箱） |
| `freeze {op_id}` | `Frozen {op_id: cur, freeze_gen}` 且 `cur == op_id` | **同操作严格幂等**：复核内核 `frozen 1`，**不递增 `freeze_gen`**，原样返回 `{frozen: true, op_id, freeze_gen}` |
| `freeze {op_id}` | `Frozen {op_id: cur, ..}` 且 `cur != op_id` | 若 `cur` 来自同一构建 VM 的 `prepare_template`（`cur == "template-prepare"`），允许捕获操作接管所有权并更新 `cur = op_id`；否则返回 `error_code: "conflict"`（拒绝跨操作覆盖既有冻结锁） |
| `freeze {op_id}` | `Running` | 切入 `Freezing` → 拿 `SpawnBarrier` 写锁 → `next_gen = last_gen + 1` → 写 `cgroup.freeze = 1` → `inotify` 等 `frozen 1`（`5s`）→ 提交 `last_gen = next_gen, state = Frozen {op_id, freeze_gen: next_gen}`。<br>若超时：回写 `0` 并等待 `frozen 0`；确认恢复 `frozen 0` 则退回 `Running` 并把 `op_id` 记入 `retired_ops`；连回退都无法确认则进入 `Failed` |
| `thaw {op_id, freeze_gen}` | `Frozen {op_id: cur, freeze_gen: g}` 且 `cur == op_id && g == freeze_gen` | 切入 `Thawing` → 写 `cgroup.freeze = 0` → `inotify` 等 `frozen 0`（`5s`）→ 将 `op_id` 推入 `retired_ops` → 切回 `Running`（**不修改 `manual_quiesced`**），返回 `{frozen: false, freeze_gen: g}` |
| `thaw {op_id, freeze_gen}` | `Running` 且 `op_id ∈ retired_ops && last_gen == freeze_gen` | **同操作幂等重放成功**：确认内核 `frozen 0`，返回 `{frozen: false, freeze_gen}`（容忍 `Thaw` 响应丢失后的宿主重试） |
| `thaw {op_id, abort: true}` | 任意状态（宿主对未知结果的 `Freeze(op_id)` 执行有界补偿撤销） | 持串行门闩互斥锁执行：<br>- 若当前 `Running`：直接将 `op_id` 写入 `retired_ops`（封杀在途迟到 `freeze(op_id)`），返回 `{frozen: false, freeze_gen: last_gen}`；<br>- 若当前 `Frozen {op_id: cur, freeze_gen: g}` 且 `cur == op_id`：执行完整解冻并将 `op_id` 写入 `retired_ops`，返回 `{frozen: false, freeze_gen: g}`；<br>- 若由其他 `cur != op_id` 持有冻结：仅将 `op_id` 写入 `retired_ops`，不动 `cur`，返回 `error_code: "conflict"` |
| `thaw {freeze_gen, reclaim: true}` | `Frozen {freeze_gen: g, ..}` 或 `Failed {last_gen: g, ..}` 且 `g == freeze_gen` | 仅供**克隆后首次激活（`releaseWorkload`）**与 **Daemon 重启 `Rebind` 恢复**使用：凭前序 `activate` 握手中读回的精确 `freeze_gen` 接管快照内继承（或 agent 重启恢复）的旧 `op_id`，解冻后将旧 `op_id` 记入 `retired_ops` 并切入 `Running` |

**统一准入判定**：Workload `2048`（除 `info` 外）与 `SpawnBarrier` 共享单一只读谓词 `is_workload_gated() = manual_quiesced || !matches!(latch.state, WorkloadState::Running)`。因此重复调用 `thaw` 绝不会意外冲掉由 `quiesce` 独立建立的 `manual_quiesced` 门禁。

### 3.4 输出管道与 `prepare_template` 有界排空

1. **普通在线捕获（`Pause` / `Checkpoint` / `Fork`）**：不等待输出 `pump` 排空，也不做不可靠的单次 `yield_now()` 假设。冻结时刻尚未被 `pump` 读入日志环的尾字节安全驻留在客体内核管道缓冲区（随 VM RAM 快照完整保存），源 VM 解冻或克隆 VM 解冻后由既有 `pump` 继续顺序消费。
2. **模板构建（`prepare_template`）防旧日志回流**：
   - `prepare_template` 要求 `in_flight == 0` 且 `sessions.is_empty()`，此时存活的仅有 `detach: true` 后台进程（其 `pump` 的 `out == None`，**不存在下游网络背压阻塞**）。
   - 执行顺序固定为：
     1. 置 `manual_quiesced = true`，核验 `in_flight == 0 && sessions.is_empty()`；
     2. 调用 `WorkloadLatch::freeze(op_id = "template-prepare")` 确认 `workload/` 达到 `frozen 1`（此后驻留后台进程不可能再向管道写入任何新字节）；
     3. 对每个存活受管进程，通知其 stdout/stderr `pump` 执行一次有界非阻塞排空（在 `frozen 1` 下最多读取内核单管道缓冲上限 `<= 64 KiB` 至 `WouldBlock`/`POLLIN == 0` 并通过 `Notify` 确认同步点），**随后**再执行 `s.logs.clear(); s.bytes = 0`；
     4. 清理 `/run/sandbox.env`、`/etc/machine-id`、`/run/sandbox-ca.pem` 与已退出进程条目，最后在 `frozen 1` 保护下执行 `syncfs(/)`。
   - 这一顺序从机制上保证了：清理日志后不会有冻结前的残余管道输出重新污染模板日志环，`syncfs(/)` 后也不会有后台写盘产生新的未刷盘脏页。

---

## 4. 协议、快照清单与宿主控制面集成

### 4.1 `sandbox-v1` 线缆协议扩展（零帧格式变更）

| 门户 | 方法 | 请求 `params` | 终帧响应 `params` | 说明 |
|---|---|---|---|---|
| `2046` (Control) | `ping` | `{}` | `{protocol:1, service:"sandbox-agent", portal:"control", features:["workload_freezer"], state:"running"\|"freezing"\|"frozen"\|"thawing"\|"failed", frozen:bool, op_id:string, freeze_gen:number}` | 暴露完整冻结状态与能力集；恢复后 `SystemAgent` 据此动态校验 `frozen == true` |
| `2046` (Control) | `freeze` | `{op_id:string}`（`1..128` ASCII 字符） | `{frozen:true, op_id:string, freeze_gen:number, populated:bool, state:"frozen"}` | 按 `op_id` 幂等获取冻结所有权并阻塞确认 `frozen 1` |
| `2046` (Control) | `thaw` | `{op_id?:string, freeze_gen?:number, abort?:bool, reclaim?:bool}` | `{frozen:false, freeze_gen:number, state:"running"}` | 支持正常同操作解冻（`op_id + freeze_gen`）、未知结果撤销（`op_id + abort:true`）与激活/重启接管解冻（`freeze_gen + reclaim:true`） |
| `2046` (Control) | `activate` | 既有字段 + `keep_frozen?:bool` | `{sandbox_id, network, identity_reset, state:"running"\|"frozen"\|"failed", frozen:bool, op_id:string, freeze_gen:number}` | `keep_frozen:true` 时绝不隐式解冻，维持当前 `WorkloadState`（若原本 `Running` 则置 `manual_quiesced=true` 暂拦新请求，待 `releaseWorkload` 放行）；`keep_frozen:false`（仅限独立测试夹具直调且当前为 `Running` 时）置 `manual_quiesced=false`，**若当前处于 `Frozen` 而未走显式 `thaw` 则返回 `conflict` 拒绝绕过代次校验** |
| `2046` (Control) | `prepare_template` | `{}` | `{quiescent:true, prepared:true, frozen:true, op_id:"template-prepare", freeze_gen:number}` | 先冻结并有界排空管道，再清理日志/身份并 `syncfs(/)` |
| `2048` (Workload) | `info` | `{}` | 既有字段 + `frozen:bool, state:"running"\|"freezing"\|"frozen"\|"thawing"\|"failed"` | `quiesced`/`frozen` 期间仍允许只读握手；`releaseWorkload` 最后据此确认 `active && !quiesced && !frozen && state=="running"` |
| `2048` (Workload) | `freeze` / `thaw` | 任意 | 失败终帧 `error_code:"unauthorized"` | 严禁租户数据门户调用冻结控制原语 |

### 4.2 快照清单特征契约（`Manifest.GuestFeatures`）

为严格兑现第二条不变量、同时将 **VMM 物理兼容性** 与 **Guest 语义能力兼容性** 解耦，在 [`internal/store/snapshot/manifest.go`](../../internal/store/snapshot/manifest.go) 中新增字段：

```go
const GuestFeatureWorkloadFreezer = "workload_freezer"

type Manifest struct {
    ID            string                  `json:"id"`
    TenantID      string                  `json:"tenant_id"`
    Image         string                  `json:"image"`
    Shape         types.Shape             `json:"shape"`
    Compatibility string                  `json:"compatibility"`
    GuestFeatures []string                `json:"guest_features,omitempty"`
    Directory     fsx.FileIdentity        `json:"directory"`
    Files         map[string]string       `json:"files"`
    FileStats     map[string]fsx.FileStat `json:"file_stats"`
    CreatedAt     time.Time               `json:"created_at"`
}
```

强制执行边界：

1. **新捕获强制要求 Freezer**：`captureVM` 要求 `guest.Freeze` 必须成功返回 `Frozen == true && FreezeGen > 0`；若连接了未升级的旧客体镜像（返回 `unauthorized` 或缺失能力），`captureVM` 直接返回 `ErrIncompatible`，拒绝产出无冻结保障的快照。封存时将 `GuestFeatures: []string{"workload_freezer"}` 写入 `manifest.json`（纳入 `ManifestSha256` 校验）。
2. **启动 VMM 前静态核验**：在 `validateCloneInputs`（`vm.go`）、`probeBootCache`（`boot_cache.go`）、`resolveWarmBacking`（`reconcile_warm_pool.go`）、`resolveSnapshotClaim`（`claim.go`）与离线 `VerifyReadySnapshots`（`reconcile_startup.go`）中统一检查 `slices.Contains(manifest.GuestFeatures, GuestFeatureWorkloadFreezer)`：
   - 宿主升级后，缺失该字段的存量 `BootCache` 在 `probeBootCache` 中立即判定为 `errInvalidBootCache` → `MaintainWarmPool` 自动淘汰旧 `BootCache` 及其关联的所有未认领 `Warm VM`，并用新镜像重建（若镜像未升级则 `Claim(image)` 自动按阶梯降级到 Tier 3 `cold` 冷启）；
   - 缺失该字段的旧租户 `Template` / `Checkpoint` 在分配启动任何 VMM **之前**即确定性返回 `ErrIncompatible`，暖池补池亦按既有 `ErrIncompatible` 分支自动跳过旧模板，绝不让不满足冻结契约的 VM 混入暖池。
3. **恢复后动态核验 `frozen == true`**：`SystemAgent(..., restore=true)` 在 `Unpause` 后的首次 `ping` 中必须验证响应包含 `features` `"workload_freezer"` 且 **`frozen == true`**；`refillOneWarmVM` 在将 `Warm VM` 持久化为 `state='running'` 进池前亦已完成该核验，任何恢复后工作负载未处于冻结态的异常实例立即销毁，绝不进入可认领池或激活流程。

### 4.3 宿主接口与建连后时钟现算

遵循 [`docs/architecture.md`](../../docs/architecture.md) 端口-适配器边界与 `WriteLockFree()` 约束：

1. **`internal/host/guest.go` 与 `internal/sandbox/sandbox.go`**：
   ```go
   type GuestFreeze struct {
       Frozen    bool
       OpID      string
       FreezeGen uint64
   }

   type GuestThawRequest struct {
       OpID      string
       FreezeGen uint64
       Abort     bool
       Reclaim   bool
   }
   ```
   `host.GuestAgent` 与 `sandbox.Guest` 新增 `Freeze(ctx, resource, opID)`、`Thaw(ctx, resource, req)`、`SyncClock(ctx, resource)`，并令 `Activate` 返回 `(host.GuestFreeze, error)`。
2. **`clock_sync` 建连后现采时间戳**：在 [`internal/host/guest/system.go`](../../internal/host/guest/system.go) 中，将 `now := time.Now()` 移至 `dialControl` 返回 `conn` **之后**、`protocol.WriteFrame` 紧邻之前，消除并发 `Fork` 下的 vsock 建连重试排队偏差。

### 4.4 捕获流水线（`captureVM`）与三态结果故障恢复

正如 [`internal/host/guest/control.go:80`](../../internal/host/guest/control.go) 所声明（*"An error cannot prove that a mutation did not happen"*），且 `sandbox-agent` 在独立 Tokio task 中执行 RPC，宿主对 `Freeze`、`Pause` 与 `Thaw` 必须按**三态结果（明确未生效 / 明确已生效 / 结果未知）**处理，且所有脱离调用方 `ctx` 取消的补偿操作**必须包裹独立硬超时**：

```go
const captureRecoveryTimeout = 10 * time.Second

func detachedRecoveryContext(parent context.Context) (context.Context, context.CancelFunc) {
    return context.WithTimeout(context.WithoutCancel(parent), captureRecoveryTimeout)
}
```

**`captureVM`（使用 `plan.opID` 作为 `Freeze` 操作身份）故障与未知结果处置矩阵**：

| 阶段与观测结果 | 判定类别 | 宿主确定性补偿动作（使用 `detachedRecoveryContext`） | 补偿失败后的终态兜底 |
|---|---|---|---|
| `Freeze(ctx, res, plan.opID)` 在写出请求帧前连接即失败，或收到客体结构化明确拒绝且客体报告 `frozen == false` | **明确未冻结** | 仍调用一次快速 `Thaw{OpID: plan.opID, Abort: true}`（若连接可达则登记 `retired_ops`），清理 `capturing` 快照行并释放配额 | 若连接本身不可达（客体未启动/已死），无需持有冻结锁；直接报错返回 |
| `Freeze(ctx, res, plan.opID)` 超时、连接中途断开或调用方 `ctx` 取消 | **结果未知（Outcome Unknown）** | **绝不假设客体已回滚**！在 `10s` 独立恢复上下文中调用 `Thaw{OpID: plan.opID, Abort: true}`：<br>- 若客体尚未收到 `freeze`：登记 `retired_ops` 封杀迟到帧并确认 `frozen == false`；<br>- 若客体已冻结：当场解冻并登记 `retired_ops` | 若 `Abort` 补偿本身超时或返回错误（无法证明客体已恢复 `Running`）：**立即对运行态源沙箱调用 `fenceSandbox(sandboxID, FenceReasonUncertainCapture)`** |
| `Freeze` 成功拿到 `(plan.opID, G)`，随后 `backend.Pause` 或 `capturePausedArtifacts` 失败/取消 | **明确已冻结（VMM 可能已暂停）** | 1. 若 `Pause` 已调用（含 `Pause` 返回未知错误）：先在 `10s` 恢复上下文中调用 `backend.Unpause`（幂等确认 VMM 非 Paused）；<br>2. 调用 `Thaw{OpID: plan.opID, FreezeGen: G}` 解冻工作负载 | `Unpause` 或 `Thaw` 任一未能确认成功 → **立即调用 `fenceSandbox(sandboxID, FenceReasonUncertainCapture)`** |
| `ResumeAfter == true`（在线 `Checkpoint` / 运行中 `Fork`）：产物抓取完成，执行 `Unpause` 或 `Thaw{OpID: plan.opID, FreezeGen: G}` 失败 | **恢复源沙箱结果未知** | 若 `Thaw` 超时，在剩余恢复预算内重试一次同参幂等 `Thaw{OpID: plan.opID, FreezeGen: G}` | 仍未确认成功 → 中止快照发布、回收 `capturing` 快照，并**立即调用 `fenceSandbox(sandboxID, FenceReasonUncertainCapture)`** |

**租约已过期 `Pause`（`OnExpirePause` 且 `now >= settings.Deadline`）重试契约**：
- 租约过期后不设置 `fenced=1` 隔离，以便 `ExpireLeases` 重试收敛：`pauseLocked` 在 `captureVM` 前向 `Settings.PauseOpID` 持久化本次退场冻结身份（并在 `UpdateSandboxPaused` 提交及 `Resume` 中清零）；`plan.opID` 仍为每次尝试生成独立 `rawDir` staging 路径。
- `freezeForCapture` 与 `recoverCaptureState` 在执行 `Unpause` / `Freeze` 前必须先调用 `SetNetworkEnabled(false)` 断网（fail-closed）。
- 过期 `Pause` 在 `Freeze` 阶段之后失败时仅做断网 + `Unpause`，**绝不调用 `Thaw` 或 `AbortFreeze`**，避免唤醒已过期工作负载并保持 `PauseOpID` 未退休；后续 `ExpireLeases` 重试直接沿用 `Settings.PauseOpID` 触发客体原生同 `op_id` 幂等 `Freeze`。
- 绝不吞并外来 `op_id` 的 `Frozen` 或 `Failed` `ErrConflict`；仅当客体明确返回 `ErrConflict` 且 `state == "running" && !frozen`（证明 `PauseOpID` 因前次客体侧冻结超时回滚而进入 `retired_ops`）时，才轮转一次新 `PauseOpID` 并重调 `Freeze`。

### 4.5 两阶段激活（`prepareActivation` / `releaseWorkload`）与 `Fork` 批次屏障

将原单体 `activateVM` 拆分为职责边界清晰的两个阶段函数：

```mermaid
flowchart LR
    subgraph Phase1["Phase 1: prepareActivation（工作负载全程不放行）"]
        N0["SetNetworkEnabled(false)"] --> Pol["configureVMNetworkPolicy"]
        Pol --> Chk["若 expectFrozen: 校验或由 Activate 确认 frozen==true<br/>若 ProvisionWarm: SyncClock"]
        Chk --> Act["guest.Activate(keep_frozen=true)"]
        Act --> Eg["bindVMEgress"]
        Eg --> N1["若 Direct: SetNetworkEnabled(true)"]
    end

    Phase1 --> Gate{"多分支 Fork 批次屏障<br/>全部 N 分支 Phase 1 成功？"}
    Gate -->|任一失败| Rollback["整批回滚销毁<br/>（全部分支仍处于 frozen 1，零业务执行）"]
    Gate -->|全部成功 / 单实例| Phase2

    subgraph Phase2["Phase 2: releaseWorkload（授权释放执行权）"]
        Rel{"持有冻结态<br/>prepared.Freeze.Frozen?"} -->|是| Thaw["guest.Thaw(FreezeGen, Reclaim: true)"]
        Rel -->|否（Cold / 运行态 Configure）| Open["guest.Activate(keep_frozen=false) 或解闸"]
        Thaw --> Info["guest.Info（确认 active && !quiesced && !frozen）"]
        Open --> Info
    end
```

五类业务入口的精确行为对照：

| 场景 | `expectFrozen` | `ResetIdentity` | `prepareActivation` 强校验 | 批次屏障 | `releaseWorkload` 动作 |
|---|---|---|---|---|---|
| **Cold Claim** | `false` | `false` | 校验 `act.Freeze.Frozen == false` | 单实例 | 解除 `manual_quiesced` 并经 `Info` 确认就绪 |
| **Clone Claim**（`BootCache` / `Template` / `Checkpoint`） | `true` | `true` | **强校验 `act.Freeze.Frozen == true`**（否则报 `ErrIncompatible` 回滚） | 单实例 | `Thaw{FreezeGen: G, Reclaim: true}` + `Info` |
| **Warm Claim** | `true` | `true` | 先执行 `SyncClock` 消除驻池漂移，**强校验 `act.Freeze.Frozen == true`** | 单实例 | `Thaw{FreezeGen: G, Reclaim: true}` + `Info` |
| **Resume** | `true` | `false`（保留原身份） | **强校验 `act.Freeze.Frozen == true`** | 单实例 | `Thaw{FreezeGen: G, Reclaim: true}` + `Info` |
| **Batch Fork (1–32)** | `true` | `true` | **Stage 1**：并发执行全部 N 分支 `startClonedVM` + `prepareActivation`（均强校验 `Frozen == true`） | **Stage 1 `errgroup.Wait()` 全过才进 Stage 2**；任一分支准备失败则所有兄弟分支在冻结态统一销毁 | **Stage 2**：并发对全部 N 分支执行 `releaseWorkload`，全部成功后执行 `commitForkBranches` |
| **Configure / Rebind** | `false`（自适应） | `false` | 允许客体当前为 `Running`（普通重配/重启接管）或 `Frozen`（捕获崩溃后重启对账恢复） | 单实例 | 若 `act.Freeze.Frozen == true` 则调用 `Thaw{FreezeGen: G, Reclaim: true}` 解冻，否则仅解除 `manual_quiesced`，最后 `Info` 校验 |

### 4.6 Daemon 崩溃重启对账与两类 Fence 语义（零 SQL Schema 变更）

现有 [`internal/sandbox/configure.go:170,188`](../../internal/sandbox/configure.go) 中，`Rebind` 在入口拒绝 `row.Fenced != 0`，同时在执行外部动作前自己写入 `Fenced = 1`。若 `Rebind` 写入 `Fenced = 1` 后、完成解冻并清零 `Fenced` 前 `silo` 再次崩溃，第二次启动时 `Rebind` 与 `ReconcileBindings` 会因 `row.Fenced != 0` 永久跳过该沙箱；反之，若简单放开 `Rebind` 对 `Fenced` 的检查，又会错误解封因外部状态不确定而被 `fenceSandbox` 故意隔离的危险沙箱。

**解决方案：在 `sandbox.Settings` JSON 文档（[`internal/sandbox/settings.go`](../../internal/sandbox/settings.go)）中新增内部持久化字段 `FenceReason`，严格区分两类 Fence**（SQLite `sandboxes.fenced` 列保持不变，数据面 `RequireUnfenced` 继续在 `fenced == 1` 时无条件拒绝一切外部流量）：

```go
const (
    // 过渡态可重入围栏：仅由启动恢复与 Rebind 在自身幂等重绑期间写入，允许跨多次进程崩溃自动续跑完成。
    FenceReasonRebindInProgress = "rebind_in_progress"
    // 硬隔离不确定围栏：由捕获回滚失败（Unpause/Thaw 未知）或用户 Configure 中途失败写入，禁止后台自动解封。
    FenceReasonUncertainCapture = "capture_recovery_uncertain"
    FenceReasonConfigureFailed  = "configure_failed"
)
```

确定性崩溃收敛规则：

1. **`reconcileRunningVMs`（启动单趟扫描 `vms(state='running')`）**：
   - 若 `obs.Alive && obs.Paused`：
     - 若 `vm.Purpose != "sandbox" || vm.SandboxID == ""`（暖池或构建残留 VM）：直接标记 `deleting` 交由 GC 回收；
     - 若绑定运行态 `sandbox` 且为**在途过期 `Pause` 崩溃中断**（`fenced == 0 && settings.PauseOpID != "" && !now.Before(settings.Deadline)`）：保持 `fenced = 0` 不写 `rebind_in_progress`，同样于 `5s` 超时内先 `SetNetworkEnabled(false)` 再 `backend.Unpause`，留待 `ExpireLeases` 凭 `PauseOpID` 幂等完成挂起；
     - 若绑定其他运行态 `sandbox`：检查其 `row.Fenced == 0 || settings.FenceReason == FenceReasonRebindInProgress`。满足时，**先在写事务中落盘 `fenced = 1, settings.FenceReason = "rebind_in_progress"`**，再于 `5s` 超时内强制 `SetNetworkEnabled(false)` 并调用 `backend.Unpause`（此时客体网卡 `DOWN`、新进程未绑定 Egress、且客体 `workload/` 仍处于 `frozen 1`）；若断网或 `Unpause` 失败，单对象转入 `quarantined`。
2. **`Rebind` 与后台 `ReconcileBindings` / `ensureEpochBound`**：
   - 准入条件由原来的 `row.Fenced == 0` 精确修正为：
     `row.Fenced == 0 || settings.FenceReason == FenceReasonRebindInProgress`。
   - `Rebind` 开始外部操作前，在同一写事务中写入 `fenced = 1, settings.FenceReason = FenceReasonRebindInProgress`：
     - **情况 A（`Rebind` 中途进程再次崩溃）**：下次重启时 `FenceReason` 仍为 `"rebind_in_progress"`，后台对账或首个数据面请求继续重入 `Rebind` → `prepareActivation` → `releaseWorkload`（凭 `Reclaim: true` 解冻崩溃前遗留的冻结代次），成功后原子提交 `fenced = 0, settings.FenceReason = ""`！无论连续崩溃多少次均可幂等收敛。
     - **情况 B（`Rebind` 执行 `prepareActivation` 或 `releaseWorkload` 时遭遇客体失联/解冻失败）**：若错误非临时取消而是客体状态不确定（如 `Thaw` 失败/超时），将 `FenceReason` 升级落盘为 `FenceReasonUncertainCapture`（硬围栏），停止后台无限盲目重试并保留隔离现场，直至租户显式 `Configure`（成功重走全链路后才清零）或 `Release` 销毁。
   - 对于已被标记为 `FenceReasonUncertainCapture` 或 `FenceReasonConfigureFailed` 的沙箱，`Rebind` 与 `ReconcileBindings` 严格拒绝自动放行，保持既有 fail-closed 安全边界。

---

## 5. 已收敛评审决策记录

结合首轮架构评审结论，原开放问题收敛如下：

| 决策项 | 最终选定方案 | 决策依据 |
|---|---|---|
| **1. 存量旧快照兼容策略** | **`Manifest.GuestFeatures` 强校验（拒绝无 freezer 降级捕获）** | 若允许旧客体静默跳过 `Freeze` 将直接破坏第二条核心不变量，且无法促使已有 `BootCache` 与 `Warm VM` 自动升级。在 `manifest.json` 显式记录 `guest_features: ["workload_freezer"]` 可将 VMM 物理布局与客体语义能力解耦，启动 VMM 前即可拦截不兼容产物并驱动 `BootCache` 自动重建。 |
| **2. 激活期解冻时点** | **两阶段激活（`prepareActivation` 完成后再 `releaseWorkload`）+ `Fork` 批次屏障** | 确保工作负载解冻严格晚于身份、时钟、熵池、宿主 Egress 绑定与 Direct 网卡就绪，并在多分支 `Fork` 中保证任一分支准备失败时所有兄弟分支零业务执行。 |
| **3. 孤儿冻结兜底机制** | **不设客体自动解冻看门狗；由宿主 `AbortFreeze` + 两类 `FenceReason` 重启对账收敛** | 暖池 `Warm VM` 长时冻结是合法业务态，客体定时自解冻会破坏暖池 COW 共享并在慢捕获时造成静默破冰。宿主通过带 `op_id` 的有界补偿与 `rebind_in_progress` 可重入围栏即可实现确定性恢复。 |
| **4. `/etc/hosts` 就地刷新** | **移出本 RFC，后续独立补丁落地** | 降低核心执行权状态机与协议变更的耦合面；OverlayFS copy-up、inode 保持及 `ENOSPC` 写失败防截断恢复在独立补丁中专项验证。 |

---

## 6. 分阶段实施与验收矩阵

按 3 个独立可回归阶段推进：

1. **阶段 A — Guest cgroup v2 Freezer、`SpawnBarrier` 与显式 `WorkloadLatch` 状态机**：
   - 更新 `guest/systemd/sandbox-agent.service`（`Delegate=yes`）；
   - 在 `guest/agent` 实现 cgroup v2 自举、启动期内核 `cgroup.freeze` 回读对齐、`agent/` + `workload/` 双子组迁移、`SpawnBarrier`、`pre_exec` 预打开 `cgroup.procs` FD 写入、独立于 `manual_quiesced` 的 `WorkloadLatch`（`op_id`、`freeze_gen`、`retired_ops`、`abort`/`reclaim`）以及 `prepare_template` 有界管道排空；
   - 补齐 `cargo test --locked --workspace` 单测与 rootless `systemd-run --user --scope -p Delegate=yes` 真实内核 cgroup v2 集成测试。
2. **阶段 B — 快照清单特征、宿主三态补偿、两阶段激活与崩溃对账**：
   - 扩展 `snapshot.Manifest.GuestFeatures` 及所有恢复前/暖池准入前校验点；
   - 扩展 `internal/host/guest`（`Freeze`、`Thaw`、`SyncClock`、`Activate` 返回冻结态、`clock_sync` 建连后现采时间戳）与 `test/fake/guest.go`（支持模拟丢包/延迟帧/未知结果与内核冻结态）；
   - 改造 `capture.go`（三态结果 + `detachedRecoveryContext` `AbortFreeze` + 硬围栏）、`activation.go` / `claim.go` / `resume.go` / `fork_branch.go`（`prepareActivation` + `Fork` 批次屏障 + `releaseWorkload`）以及 `settings.go` / `reconcile_startup.go` / `configure.go`（`FenceReason` 两类围栏与连续崩溃恢复）；
   - 扩展 `test/component/` 全部正常路径与对抗性故障注入用例（全程受 `WriteLockFree()` 探针监督）。
3. **阶段 C — 真实 KVM + Cloud Hypervisor 镜像与运行时 E2E 验证 + 文档收敛**：
   - 构建新版 guest boot 镜像，通过 `just e2e-guest-image` 与 `just e2e-runtime`；
   - 更新 `protocol/README.md`、`guest/README.md`、`docs/engine-integration.md` 与 `WORKAROUND.md` §2.24。

### 核心验收矩阵（正常路径 + 未知结果/崩溃故障注入）

| 类别 | 验收场景 | 必须观察到的确定性结果 |
|---|---|---|
| **拓扑与防逃逸** | 冷启真实 guest VM，检查 `sandbox-agent` 与 `exec` / `session_create` / 双重 `fork` + `setsid()` 后台进程的 `/proc/<pid>/cgroup`，并以 UID 1000 尝试写 cgroup 控制文件 | `sandbox-agent` 位于 `.../agent`，全部工作负载与 `setsid()` 后代位于 `.../workload`，父组无内部进程；UID 1000 写入返回 `EACCES` |
| **Agent 冻结期重启** | 在 `workload/cgroup.freeze == 1` 期间强杀 `sandbox-agent` 触发 `systemd` `Restart=on-failure`，随后分别测试 Workload `2048` 请求、Control `ping` 与宿主 `Rebind` | 重启后的 agent 回读内核文件进入 `Frozen` 态，`ping` 报告 `frozen: true`，Workload `2048` 拒绝执行并返回 `quiesced`，绝不出现内核已冻结但内存态误判为 `Running`；宿主 `Rebind` 可通过 `reclaim: true` 正常恢复 |
| **`SpawnBarrier` 与嵌套自冻** | 32 路并发 `exec` / `pty_open` / `session_create` 与高频 `freeze → thaw` 交叉压测；另在 `workload/nested` 预置 `cgroup.freeze = 1` 后跑宿主 `freeze → thaw` | 零 Tokio 工作线程死锁；冻结期新派生立即返回 `quiesced`；宿主 `thaw` 后顶层恢复 `frozen 0`，`workload/nested` 仍保持 `frozen 1` |
| **`Freeze` 生效后响应丢失** | 故障注入令客体已完成 `Frozen(op-A, gen=1)` 但丢弃回包使宿主 RPC 超时 | 宿主不误判为已回滚，自动在有界 `detachedRecoveryContext` 内发 `thaw{op_id:"op-A", abort:true}`：补偿可达时源沙箱确认恢复 `Running`；若补偿亦不可达，源沙箱立即被置为硬围栏 `fenced=1 (capture_recovery_uncertain)` |
| **迟到 `Freeze` 与 `Thaw` 重试** | 1) `Freeze(op-A)` 延迟未达，宿主超时后先完成 `AbortFreeze(op-A)`，随后延迟的 `Freeze(op-A)` 才抵达客体；<br>2) `Thaw(op-B, gen=2)` 生效后回包丢失，宿主重试同参 `Thaw`；另注入旧代次 `Thaw(op-A, gen=1)` | 1) 迟到 `Freeze(op-A)` 因命中 `retired_ops` 被 `conflict` 拒绝，已运行沙箱绝不被重新冰封；<br>2) 同参 `Thaw(op-B, 2)` 幂等返回成功且不篡改独立 `manual_quiesced`；旧代次 `Thaw(1)` 被 `conflict` 拒绝 |
| **HTTP 请求取消与有界补偿** | 在 `Freeze` 或 `Pause` 进行中立即取消客户端 HTTP `ctx` | 清理补偿不被已取消的 `ctx` 截断，且严格受 `10s` `captureRecoveryTimeout` 约束不会永久占锁，最终要么确认解冻恢复、要么落入硬围栏 |
| **`Fork` 批次屏障与 `Thaw` 后提交失败** | 1) 4 分支 `Fork` 中令第 4 个分支在 `prepareActivation`（`bindVMEgress`）失败；<br>2) 单实例 `Claim` / 批量 `Fork` 在 `releaseWorkload`（`Thaw`）成功后注入 SQLite 提交失败 | 1) 前 3 个已就绪分支始终未调用 `releaseWorkload`（全程 `frozen == true` 零指令放行），整批干净销毁并退还配额；<br>2) `Thaw` 后 SQLite 提交失败时完整撤销 Egress、停止并销毁候选 VM、标记 `terminated`/`deleting` 不泄漏预算 |
| **连续多次崩溃与两类 Fence 边界** | 1) 捕获 `Freeze`/`Pause` 后模拟 `silo` 崩溃 #1 → 重启进入 `Rebind` 落盘 `fenced=1 (rebind_in_progress)` 后在 `Thaw` 前再次模拟崩溃 #2 → 第二次重启；<br>2) 对标记为 `capture_recovery_uncertain` 的硬围栏沙箱重启 `silo` | 1) 第二次重启识别 `rebind_in_progress`，完成网络策略重绑与 `Thaw(reclaim=true)` 后清除 `fenced=0` 恢复服务；<br>2) `capture_recovery_uncertain` 沙箱在重启与后台对账中持续保持 `fenced=1` 隔离，绝不被自动解封 |
| **旧快照与暖池准入拦截** | 构造不含 `guest_features: ["workload_freezer"]` 的旧 `BootCache` 与旧 `Template`，以及恢复后模拟返回 `frozen: false` 的异常实例 | 旧 `BootCache` 与关联 `Warm VM` 被维护器自动淘汰重建；旧 `Template` 在启动 VMM 前即返回 `ErrIncompatible` 且不进暖池；恢复后 `frozen == false` 的异常实例无法成为 `running` 暖 VM 或完成激活 |
| **模板高输出排空与恢复后新查询可见性** | 1) `warmup` 后台进程突发写入大量 stdout 后立即调 `prepare_template`；<br>2) 在冻结态恢复后唤醒后台守护进程，分别测试 `Resume`（`ResetIdentity=false`）与 8 分支 `Fork`（`ResetIdentity=true`）在**解冻后新发起**的 `getrandom`、`CLOCK_REALTIME`、`uname`/`/etc/machine-id` 读取及首笔出网请求 | 1) `prepare_template` 在 `frozen 1` 下有界排空管道后再清日志环并 `syncfs`，捕获产物日志环无冻结前残留污染；<br>2) `Resume` 保持原 hostname/`machine-id`，`Fork` 各分支观测到新 hostname/`machine-id`，所有实例解冻后新发起的随机采样互不重复、墙钟已同步、首笔 `proxy`/`direct` 出网零未就绪拒绝 |
