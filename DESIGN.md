# Silo System Design

Silo 是一个单节点 Agent Sandbox 引擎：为不可信代码与 AI Agent 提供毫秒级启动、可暂停/存档/分叉、可程序化操作且零凭据泄漏的微虚机沙箱。

---

## 1. 模块边界

系统按**信任域**与**变更频率**划分为两个独立 OS 进程域（特权节点运行时 `silo`、非特权出站代理 `silo-egress`）、一个不可信域（`guest`）及外围无状态适配层。

### 1.1 特权节点运行时进程（`silo`）

单进程独占节点状态目录与数据目录，负责隔离计算资源与状态机真相源。

| 模块 | 拥有（Owns） | 严禁拥有（Must NOT Own） |
|---|---|---|
| `artifact` | OCI 镜像拉取/导入、只读 EROFS 根基座与启动包（kernel/init）物化、按 `diff_id` 复用的内容寻址层缓存、COW 可写根盘派生。 | 沙箱/快照生命周期、镜像构建器（Dockerfile/BuildKit）、跨节点镜像分发。 |
| `snapshot` | **唯一的不可变机器状态原语**（`disk` 或 `memory+disk` 封存目录、完整性与硬件/VMM 兼容性元数据）、通用 `Lease` 引用计数与无业务语义 `Labels`。 | `Template` / `Checkpoint` / `BootCache` / `Suspended` 等平行实体表与特化状态机（统一由 `Labels + Lease` 表达）。 |
| `sandbox` | 控制面唯一状态写权威：`Sandbox` 状态机（`creating` / `running` / `paused` / `stopped` / `killed` / `quarantined`）、租约与超时策略（TTL/`on_expire`）、每沙箱串行 Actor 协调、`Pause/Resume/Snapshot/Fork` 编排、宿主机硬容量预留、幂等表、启动与周期收敛（Reconciler）。 | 平行暴露的 `VM` 业务实体（VMM 只是瞬态运行句柄）；实时工作负载流转发；明文凭据保管与 L7 代理实现。 |
| `workspace` | 数据面接入守门人：校验沙箱存活/未隔离/代数一致/租约有效、维护活跃流连接表与驱逐钩子、透传到 Guest `Workload` 通道的原始流（`exec`/`fs`/`port_forward`）。 | 直接修改沙箱状态或租约（不自发续租、不修补宿主机策略）；直接操作底层 VMM 或读取密钥。 |
| `runtime` | 无状态宿主机执行驱动：VMM（Cloud Hypervisor/Firecracker）进程托管、jail/seccomp/降权 UID、cgroup v2、COW 磁盘挂载、netns 与 L3/L4 默认拒绝防火墙（nftables/eBPF）、外部代理 socket 挂载、基于进程收据的物理观测（`Inspect`）。 | 数据库状态、业务目录、重试循环、密钥真值。所有动作基于控制面传入的冻结资源描述符执行。 |
| `store` & `gc` | 单写者 SQLite 事务边界（`WithWriteTx`）、节点排他文件锁、按依赖拓扑执行的垃圾回收器。 | 跨 SQL 事务持有阻塞 I/O；依赖业务含义决定保留与否（只认活跃引用与 `Lease`）。 |

### 1.2 非特权出站与凭据代理进程（`silo-egress`）

以独立非特权 OS 进程运行，与特权 VMM 控制进程隔离内存与权限域。

| 模块 | 拥有（Owns） | 严禁拥有（Must NOT Own） |
|---|---|---|
| `egress` | 每沙箱隔离的代理监听端点（UDS/vsock）、L7 域名白名单与私网/元数据防绕过守卫、托管凭据真值与 MITM CA 私钥、精确 Host 凭据注入、同步落盘的出站审计日志。 | root、`/dev/kvm`、netns/cgroup 操作权限；控制面 SQLite 写权限。 |

### 1.3 不可信执行域（`guest`）

| 组件 | 拥有（Owns） | 严禁拥有（Must NOT Own） |
|---|---|---|
| `guest/init` | PID 1 初始化：按设备标识挂载只读下层 + COW 上层（overlayfs）、收割僵尸进程、拉起并守护 `guest/agent`。 | 任何宿主机侧状态决策或外部网络配置权。 |
| `guest/agent` | vsock 双通道物理隔离：<br>1. `Control` 通道（仅宿主机可达）：激活配置、快照前静默（quiesce）、恢复/Fork 后时钟与熵池及身份重置。<br>2. `Workload` 通道（数据面透传）：`exec`/PTY、文件操作、原始 TCP `port_forward`。 | 资源所有权自证、配额计数权威、真实外部凭据。Guest 侧全部响应均视为不可信协作回执。 |

### 1.4 边缘薄适配层与系统外边界（Non-Goals）

- **边缘无状态适配层（`edge`）**：原生 HTTP 控制/数据 API、本机 peer-cred 运维 UDS、可选协议兼容层（如 E2B 适配）、Preview 反向代理、Warm Pool 供给控制器。只调用上述核心模块公开契约，禁止穿透内部锁或写数据库。
- **明确不做的事（系统外由调用方/部署方负责）**：
  - 不做容器运行时（OCI Runtime/CRI）与长寿命微服务编排（Service Mesh、滚动发布、多容器 Pod）。
  - 不做 VMM 本身（直接消费成熟 Hypervisor）。
  - 不做多节点集群调度、跨机热迁移与跨节点对象存储快照同步。
  - 不做全局多租户 IAM/SSO、商业计费账单、公网边缘网关（边缘 TLS、WAF、泛域名路由）。
  - 不做通用 OCI 镜像构建器（BuildKit）与 Agent 业务工作流框架。

---

## 2. 核心不变量

每条不变量均须在设计、代码路径与测试中强制成立。

### 2.1 状态与并发不变量
- **I1（单写者短事务）**：所有控制面持久化写入必须经由单写者 `WithWriteTx` 序列化提交；写事务回调内只允许纯本地 SQL，严禁包含 VMM 启停、Guest RPC、磁盘复制、镜像下载或网络调用。
- **I2（单实例串行化与代数防漂移）**：同一 `Sandbox` 的全部生命周期变更按单实例串行执行；每次进入 `running` 或完成重配必须单调递增 `generation`。数据面准入与宿主机副作用必须校验 `generation` 一致，过期代数立即拒绝。
- **I3（物理事实优先于元数据）**：任何物理状态跃迁必须采用三段式——`短事务写过渡态并预留资源 -> 无锁执行宿主副作用 -> 短事务提交终态或回滚标记回收`。控制面绝不以 Guest 回复作为物理状态权威，只采信 `runtime.Inspect` 对进程收据与内核对象的观测。

### 2.2 不可变资产与回收不变量
- **I4（资产物理不可变）**：已就绪的 `Artifact` 与 `Snapshot` 内容严格只读不可变；任何沙箱启动、Clone、Resume、Fork 只能通过 COW 派生，禁止原地修改共享基座或源快照。
- **I5（零悬空引用与单调拓扑 GC）**：凡被非终态 `Sandbox`（含 `paused`）、有效 `Lease` 或进程内活跃操作 Pin 引用的 `Snapshot`/`Artifact` 禁止删除。GC 严格按 `Destroyed Sandbox -> Unreferenced Snapshot -> Unreferenced Artifact` 拓扑序推进。

### 2.3 安全、网络与凭据不变量
- **I6（默认拒绝与五步激活序）**：沙箱网络默认全拒绝，且 L3/L4 与 L7 均恒定阻断宿主机内网、环回及云元数据网段。无论冷启动、Resume、Fork 或 Reconfigure，激活必须严格遵守：
  1. 关闭 VM 网卡（`NIC down`）；
  2. 安装或撤销内核级 L3/L4 策略与代理挂载点；
  3. 通过 Guest `Control` 通道写入仅含占位符的配置、CA 证书与恢复重置指令；
  4. 在 `silo-egress` 中原子绑定策略与内存真密；
  5. 仅当策略允许直连且前置步骤全部验证通过时，才打开 VM 网卡。
  任一步失败必须立即中止并撤销已产生的前置绑定。
- **I7（密钥零落地 Guest 与权限域隔离）**：真实凭据与 MITM CA 私钥仅驻留于非特权 `silo-egress` 进程域，永不存入控制面 SQLite、永不进入 Guest 内存或环境变量、永不出现在日志与错误响应中。凭据注入仅支持精确 Hostname 匹配，禁止任何通配符。
- **I8（审计 Fail-Closed）**：`silo-egress` 执行凭据注入或策略放行前，必须先同步持久化审计事件；审计写入失败必须拒绝请求，禁止降级放行。
- **I9（控制面变更即刻驱逐数据面）**：`Sandbox` 离开 `running`（`paused`/`stopped`/`killed`/`quarantined`）或 `generation` 递增前，必须同步切断该沙箱全部已追踪的数据面流并撤销 `egress` 绑定。

### 2.4 快照恢复与崩溃收敛不变量
- **I10（恢复后 Guest 卫生）**：任何从内存快照 Resume 或 Fork 的沙箱，在提交为 `running` 前必须经由 `Control` 通道完成墙上时钟校准、内核熵池（RNG）重播、主机名与网络身份重置；未确认完成不得对外放行。
- **I11（不确定即隔离，绝不盲杀）**：进程启动必须先完成崩溃收敛再开放服务监听。对能证实进程收据的存活实例执行收养（re-attach）并重建 `egress` 绑定；对收据失效、元数据损坏或物理归属无法证伪的对象转入 `quarantined` 并继续计入宿主机容量账本，严禁猜测 PID 强杀或静默删除。

---

## 3. 数据流 / 拓扑关系

### 3.1 依赖与信任域拓扑

依赖方向严格单向，跨进程域仅通过受控 IPC（本地 UDS / vsock）通信：

- **外部调用方 → `edge`**（HTTP / 运维 UDS / 可选兼容适配）：无状态协议解码与鉴权。
- **`edge` → 核心模块**：
  - 生命周期、快照、运维隔离 → `sandbox`
  - `Exec` / `FS` / `PortForward` → `workspace`
  - 镜像导入 → `artifact`；显式回收 → `gc`
- **`sandbox`（特权控制面）→ 下游协作**：
  - 根盘派生 → `artifact`
  - 快照 Pin / 封存 / `Lease` 管理 → `snapshot`
  - 短事务持久化 → `store`
  - VMM / cgroup / netns / nftables 执行与 `Inspect` → `runtime`
  - 激活 / 静默 / 恢复重置 → `guest/agent (Control 通道)`
  - 策略与真密绑定 / 撤销 → `silo-egress (egress)`
  - 变更前驱逐活跃连接 → `workspace`（单向回调钩子）
- **`workspace`（数据面）→ 下游协作**：
  - 只读校验状态、租约与 `generation` → `store`
  - 实例收据验活 → `runtime`
  - 打开原始双工流 → `guest/agent (Workload 通道)`
- **`artifact` / `snapshot` → `store`**；**`gc` → `store` + `runtime`**（按拓扑序清理物理文件与元数据）。
- **`guest` ↔ `silo-egress`**：受控出站流量经隔离的 UDS/vsock 代理端点进入 `silo-egress`，二者均无 `store` 访问权。
- **禁止边**：`runtime` 与 `egress` 互不感知且均不碰控制面数据库；`workspace` 不写控制面状态；任何底层模块不得反向依赖 `edge`。

### 3.2 关键数据流

#### A. 供给与激活流（冷启动 / Resume / Clone / Fork）
1. `edge` 校验调用方请求与 `Idempotency-Key`，交由 `sandbox`。
2. `sandbox` 在短 `WithWriteTx` 中：校验宿主机硬容量、登记幂等键（`in_flight`）、锁定/Pin 来源 `Artifact` 或 `Snapshot`、写入 `Sandbox=creating` 及新 `generation`。
3. 释放 DB 锁，并行/无锁执行宿主副作用：通过 `artifact`/`snapshot` COW 派生可写盘 → `runtime` 启动或恢复 VMM → 严格执行 **I6 五步激活序**（内存快照路径含 **I10 恢复卫生重置**）。
4. `sandbox` 在短 `WithWriteTx` 中提交 `Sandbox=running` 并写回幂等响应；释放操作级内存 Pin。

#### B. 工作负载数据流与控制面打断流
1. **数据面准入与建流**：调用方经 `edge` 进入 `workspace` → 只读校验目标沙箱为 `running`、未 `quarantined` 且租约未过期 → 调用 `runtime.Inspect` 确认 VMM 存活且实例收据匹配 → 二次核验 `generation` 未漂移并登记到连接表 → 打开 `guest/agent` 的 `Workload` 通道双工流。
2. **控制面并发打断**：`sandbox` 在单实例 Actor 内执行 `Pause`/`Kill`/`Reconfigure` 时，先标记过渡态或递增 `generation` → 同步调用 `workspace.Evict(sandbox_id)` 切断该沙箱全部已追踪连接 → 再撤销 `egress` 绑定并执行宿主机停机或抓拍。

#### C. 快照捕获与休眠流（Snapshot / Pause）
1. `sandbox` 在单实例 Actor 内先驱逐活跃数据面流（如 Pause）或冻结写操作，通过 `Control` 通道要求 Guest 执行 `quiesce` 落盘静默。
2. `runtime.Pause` 暂停 VMM，`runtime.Capture` 写出内存与磁盘增量到暂存目录，`snapshot` 校验完整性与兼容性标识后原子封存并创建对应 `Lease`/`Labels`。
3. 若为在线快照（Checkpoint/Fork 源）：`runtime.Unpause` 恢复运行；若为 `Pause`：释放 VMM 与计算资源，将 `Sandbox` 状态置为 `paused` 并关联该快照引用。

#### D. 受控出站与真密注入流
1. Guest 内不可信代码携带占位符发起 HTTP/HTTPS/SOCKS 请求；内核 L3/L4 规则阻断一切直连宿主机内网与未授权公网，流量仅能进入挂载给该沙箱的 `silo-egress` 代理端点。
2. `silo-egress` 执行主机名白名单校验与 DNS 解析后 IP 守卫（防 DNS Rebinding 指向私网/元数据地址）。
3. 命中精确授权 Host 且含合法占位符时，先向本地审计日志**同步落盘**决策事件（不含真密与完整 URL），成功后再在内存中替换为真实凭据并转发上游。

#### E. 崩溃收敛与拓扑 GC 流
1. **启动收敛**：`artifact` 清理未完成导入 → `sandbox` 将崩溃前 `in_flight` 幂等键标为 `outcome_unknown`、将未完成创建的沙箱与未封存快照标记待回收、逐一 `runtime.Inspect` 活跃实例（证实存活则 re-attach 并重建 `egress` 绑定；已死则转 `stopped`/`failed`；无法证明归属或元数据损坏则转 `quarantined`）→ 完成后开放监听。
2. **拓扑 GC**：按 `Destroyed Sandbox -> 无活跃引用且无 Lease 的 Snapshot -> 无活跃引用的 Artifact/Layer` 顺序先校验引用再删物理文件最后删元数据行；全过程受 `dry_run` 与时间/批量预算约束。

---

## 4. 错误处理约定

### 4.1 统一错误分类与重试契约

内部模块统一返回带哨兵原因（Sentinel）的结构化错误，只在最外层 `edge` 边界映射为协议状态码与明确的重试指令，禁止在内部层提前吞错或做隐式语义转换。

| 错误类别 | 典型触发场景 | 边界状态码 | 可重试性 | 调用方约定 |
|---|---|---|---|---|
| `InvalidInput` | 参数非法、规格越界、策略格式错误 | `400` | 不可重试 | 修正请求参数后再发。 |
| `NotFound` / `Unauthenticated` / `NotVisible` | 对象不存在、凭据无效、跨作用域访问 | `404` | 不可重试 | **反枚举合并**：对外统一返回 404，不泄露跨作用域对象是否存在。 |
| `Forbidden` | 非运维主体调用节点管理面或越权操作 | `403` | 不可重试 | 权限不足，禁止重试。 |
| `Conflict` | 状态机不允许该跃迁、代数过期、同幂等键不同请求体 | `409` | 不可盲重试 | 先读最新状态机再决定下一步。 |
| `InFlight` | 相同幂等键的在途请求尚未完成 | `409` | **允许退避重试** | 保持相同 `Idempotency-Key` 退避重试。 |
| `Exhausted` / `Draining` | 宿主机 CPU/RAM/Disk 容量不足、节点已进入排空 | `429` / `503` | **允许退避重试** | 遵循 `Retry-After` 退避或由上层切换节点。 |
| `Incompatible` | 快照与当前 VMM/内核/CPU 不兼容、Guest 协议版本不匹配 | `422` | 不可重试 | 无法在当前节点恢复，需冷启动或路由至兼容节点。 |
| `OutcomeUnknown` | 跨过物理副作用边界后发生崩溃、超时或未知物理中断 | `503` | **严禁自动重试** | 必须先查询目标真实状态（`Get`/`List`）确认结果后再做补偿。 |
| `Internal` | 未预期内部故障 | `500` | 按幂等键谨慎处理 | 仅返回脱敏错误码与关联追踪 ID。 |

### 4.2 副作用边界与幂等错误规则
- 写操作在执行首个不可逆物理副作用前必须置位 `mutated` 标记：
  - **未越过边界的确定失败**（参数校验失败、容量预检失败、前置状态冲突）：删除或释放 `in_flight` 幂等键，允许调用方修正后复用。
  - **已越过边界的任何错误、超时或 panic**：严禁删除幂等键，必须将其持久化为 `outcome_unknown`，阻断 blind retry 造成重复创建或双重副作用。
- 相同 `Idempotency-Key` 携带不同规范化请求体哈希时，直接返回不可重试 `Conflict`。

### 4.3 物理不确定性与 Quarantine 约定
- `runtime.Inspect` 面对无法验证的宿主态（进程收据缺失/损坏、PID 复用无法证伪、cgroup/netns 状态异常、I/O 错误）时，必须返回显式 `ErrUncertain`，**严禁将其折算为 `NotFound` 或“进程已退出”**。
- 遇到 `ErrUncertain` 或关键元数据损坏的沙箱立即转入 `quarantined`：
  - 保留全部宿主机目录、cgroup 现场与容量预留（防止容量账本超卖）；
  - 拒绝一切数据面接入与普通生命周期变更；
  - 仅允许运维通过本机管理 UDS 执行 `list -> inspect -> purge`；非 `force` 模式下只要所属 cgroup 仍有活进程即返回 `Conflict` 拒绝清理。

### 4.4 安全路径 Fail-Closed 约定
以下任何故障必须立即**中止操作或拒绝放行**，绝不降级、跳过或回退到宽松模式：
- L3/L4 防火墙安装或校验失败；
- Egress 策略加载失败、DNS 解析结果包含禁止网段、MITM 证书/凭据查找异常；
- 出站审计事件同步落盘失败；
- Guest `Control` 通道激活失败或快照恢复后时钟/RNG/身份重置未获明确确认。

### 4.5 脱敏与可观测性约定
- **对内（结构化日志）**：在错误产生点记录一次完整上下文（`op`、`sandbox_id`、`generation`、`cause`），避免沿调用栈重复打日志。
- **对外（API 响应与审计日志）**：强制剥离真实凭据值、HTTP Authorization/Cookie 头、完整请求 URL/Query、宿主机绝对路径、SQL 语句与内部堆栈。
