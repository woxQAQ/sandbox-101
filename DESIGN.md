# Silo Design

Silo 是一个单节点 Agent Sandbox 引擎：在单台 Linux 宿主机上为不可信代码与 AI Agent 提供毫秒级供给、可休眠/快照/分叉、可实时接入工作负载且零明文凭据暴露的微虚机（MicroVM）计算环境。

---

## 1. 系统定位与边界

### 1.1 核心定位
- **单节点微虚机执行与状态引擎**：运行于单台 Linux 宿主机之上，提供毫秒级沙箱供给、机器状态冻结/恢复/分叉、工作负载流式接入、宿主机物理容量硬核算，以及纯 `virtio-vsock` 驱动、零虚拟网卡（无 L3 直连）且零明文凭据暴露的受控出站网络。
- **无账户状态的原语内核**：引擎不维护多租户账户体系、商业配额账本或集群调度拓扑，仅作为确定性的单机隔离执行与状态内核，向上层调度平台、边缘网关或直连调用方暴露最小正交原语。

### 1.2 系统外边界
- **基础设施与多机编排**：VMM 自身实现（单一绑定 Cloud Hypervisor，不设跨 Hypervisor 抽象层）、容器编排、通用镜像构建器（Dockerfile/BuildKit）、多节点调度、跨机迁移、跨节点制品分发、全局 IAM 与商业计费。
- **集群路由与节点扩缩容（Scheduler / Autoscaler）**：跨节点亲和路由与扩缩容位于引擎外（多机部署时由驻留本机的外部节点代理经 UDS 运维接口执行镜像管理、节点排空与容量采集）；引擎仅上报节点健康与可调度可用容量（原始空闲容量 + 可抢占待命缓存容量），不暴露预热池对象或水位控制协议。
- **边缘接入网关与协议生态（Preview 反向代理、E2B 兼容层等）**：泛域名路由、HTTP Cookie/CORS 隔离、WebSocket 代理及第三方协议有状态会话翻译均作为独立非特权网关运行在引擎外，底层消费引擎的控制接口与受限流接入原语。

---

## 2. 领域模型与生命周期

Silo 对外暴露 **`Image`、`Snapshot`、`Sandbox` 三类公开领域对象**，对内以隐藏的 **`Instance`** 作为宿主机物理执行载体，辅以标识持久化状态演进的**状态修订号（`revision`）**与二值**准入栅栏（`Admission Gate`）**：

| 领域对象 | 核心语义 | 状态演进 | 可见性 |
|---|---|---|---|
| **`Image`** | 从远端 OCI Registry 或本地 OCI 产物导入、唯一以单平台 Manifest `digest` 寻址的不可变静态根文件系统（未压缩直读 EROFS）、启动包（`kernel/init`）与默认环境元数据 | `importing -> ready -> deleting` | 节点公共资源 |
| **`Snapshot`** | 封存的不可变全量机器状态（`memory + device + 可写磁盘层增量` 及宿主机兼容性指纹） | `capturing -> ready -> deleting` | `namespace` 私有资源 |
| **`Sandbox`** | 承载工作负载的逻辑计算环境，持有不可变规格/编排标签/到期策略、可变宿主机出站策略（`allowed_hosts` 与 `SealedBlob`）、有效租期及状态修订号 `revision` | `creating -> running <-> paused -> failed \| destroyed` | `namespace` 私有聚合根 |
| **`Instance`** | 承载单次微虚机执行的宿主机物理载体（私有 COW 可写卷、专属 `cgroup v2` 叶节点、离线空 `netns`、VMM 进程收据及算力/磁盘占用） | `starting -> standby \| active -> releasing -> released` | 引擎内部载体（对外隐藏） |

### 模型关系与运行态语义
1. **`Instance` 归属与单向流转（`Standby Cache -> Sandbox -> released`）**：
   - 每个 `Instance` 自诞生起即归属于内部**待命缓存（`Standby Cache`）**（仅针对公共 `(Image, shape)` 预启动至 `guest/agent` 就绪握手后冻结 vCPU，无 `namespace`、无凭据、无外部网络，处于 `starting | standby`）或归属于某个 **`Sandbox`**，不存在无主实例。
   - 待命 `Instance(standby)` 划归 `Sandbox` 的接管**严格单向不可逆**；一旦绑定 `Sandbox`，无论后续激活失败或销毁均直接转入 `releasing`，永不退回 `Standby Cache`。同一 `Sandbox` 至多绑定 1 个生效中的 `Instance`（清退中的旧 `releasing` 实例可短暂并存并持续占用硬容量账本直至 `released`）。
2. **状态修订号（`revision`）、物理载体标识（`instance_id`）与准入栅栏（`Admission Gate`）**：
   - **`revision`（状态修订号）**：`Sandbox` 聚合根在 `store` 中的持久化单调递增版本号（OCC / CAS 乐观并发锚点）。`Create` / `Fork` 初始为 `1`，每次提交对外可见的状态变更（`Renew` 及节流落库的 `auto_renew`、`SetEgress`、`Pause`、`Resume`、置 `failed` 或 `Destroy`）原子递增 `1`；写入或清除 `pending_op` 不单独递增。成功的在线 `Capture`、`Fork` 和热收养均保持原沙箱的 `revision` 不变。控制面变更支持可选前置条件 `expected_revision`（失配零副作用返回 `Conflict`），供外置调度器/回收器防过时观测误操作并排定无时钟因果偏序；**`revision` 不进入 `Capability` 鉴权载荷**。
   - **准入栅栏（`Admission Gate`）**：`core` 为每个 `Sandbox` 维护的内存二值门禁，状态为 `closed` 或 `open(instance_id)`。`instance_id` 唯一锚定当前活跃的物理微虚机化身（隔离前后不同 `Instance`）；栅栏关闭时同步切断已登记的全部活跃入站工作负载流。
3. **两类静态源（`Image` 与 `Snapshot`）的对称分工**：
   - 二者均为显式创建（`Import` / `Capture`）、显式删除（`Delete`）、无自动过期计时器的不可变只读源；全系统唯有 `Sandbox` 持有时间租期（`TTL`）。
   - `Image` 实体唯一以单平台 Manifest `digest` 标识，节点同时维护规范化 OCI 引用（`repo:tag` 或多架构 `repo@sha256:...`）至本地 `ready` `Image.digest` 的引用索引：`Create` 按本地优先（`IfNotPresent`）0ms 解析命中并复用 `Standby Cache`，未命中时在宿主机 Registry 策略与并发配额约束下按需拉取，创建落库即永久固化绑定不可变单平台 `digest`；UDS `Import` 则专责宿主机本地制品导入、节点预热与显式 Tag 刷新。`Snapshot` 统一保存全量机器状态（不设仅磁盘变体或跨 `namespace` 公开快照）。`Pause` 产生的内部休眠快照复用同一物理格式，专属绑定于 `Sandbox`。`Resume` 或 `Destroy` 解除绑定后，快照转入 `deleting`，直至所有引用它的恢复实例与分叉实例均已 `released` 才物理回收。
4. **沙箱操作与状态映射**：

| 操作 | `Sandbox` | `Image` / `Snapshot` | `Instance` | `Admission Gate` 与出站绑定 |
|---|---|---|---|---|
| **创建（`Create`）** | 新建 `Sandbox`（`rev=1`） | 解析公共 `Image`（裸 `digest` 或远端 OCI 引用，未命中按需拉取并固化为单平台 `digest`）或引用同 `namespace` `Snapshot` | `Image` 源优先接管匹配的 `standby` 实例；否则按需新建 | 卫生重置与出站绑定后 `open(inst)` |
| **分叉（`Fork`）** | 从同 `namespace` 的 `running \| paused` 父沙箱新建子 `Sandbox`（`rev=1`，父 `rev` 不变） | 不生成持久化 `Snapshot`（共享父底层只读源引用） | 父沙箱原态无损；按父当前规格 COW 派生子 `Instance` | 子实例卫生重置与出站绑定后 `open(child_inst)` |
| **续期（`Renew`）** | 重设租期窗口与到期时间（`rev+1`） | 不变 | 原位不变 | 保持原准入状态，不断流 |
| **出站配置（`SetEgress`）** | 更新宿主机出站白名单 `allowed_hosts` 与 `SealedBlob`（`rev+1`） | 不变（`paused` 保留内部休眠快照） | 原位不变（零客户机交互） | 入站保持 `open(inst)` 不断流；`silo-egress` 原子热切并切断违规存量出站连接 |
| **捕获（`Capture`）** | 保持 `running`（`rev` 不变） | 封存生成同 `namespace` 新 `Snapshot` | 短暂暂停捕获后继续运行 | 沙箱互斥锁串行挂起新准入，捕获后恢复 |
| **休眠（`Pause`）** | 转入 `paused`（`rev+1`），绑定内部休眠快照 | 封存内部休眠 `Snapshot` | 释放销毁（`releasing -> released`） | 立即 `closed` 断流并吊销出站绑定 |
| **恢复（`Resume`）** | 从 `paused` 转回 `running`（`rev+1`） | 从内部休眠 `Snapshot` 派生，成功后解除持有 | 新建 `Instance`（新 `instance_id`） | 卫生重置与出站绑定后 `open(new_inst)` |
| **销毁（`Destroy`）** | 转入 `destroyed`（`rev+1`）并解除内部休眠快照持有 | 引用随 `Sandbox` 与 `Instance` 释放而解除 | 推进释放（`releasing -> released`） | 立即 `closed` 断流并吊销出站绑定 |

---

## 3. 作用域与授权模型

- **零注册逻辑作用域（`namespace`）**：节点不设作用域注册表，`namespace` 由验签通过的 `Capability` 即时声明并在 `Sandbox` / `Snapshot` 创建时不可变更地绑定。`Image` 恒为节点公共只读源；`Snapshot` 与 `Sandbox` 恒封闭于单一 `namespace`。认证后的跨 `namespace` 访问统一反枚举为 `NotFound`；`Idempotency-Key` 按 `namespace` 独立分区。`namespace` 仅界定控制归属，同域不同 `Sandbox` 物理上完全隔离；创建时写入的 `Labels` 仅供外部检索过滤，不参与权限或生命周期判定。
- **离线验签 `Capability`（远程 TCP 接入）**：仅凭节点信任密钥离线核验签名与有效期 `exp`。声明所属 `namespace` 与操作权限集，支持按最小权限收窄至**单一 `sandbox_id`、指定端口，以及是否允许按需唤醒（`wake_on_access`）或自动续期（`auto_renew`）**（跨 `Pause <-> Resume`、`Renew` 与 `SetEgress` 持续有效，靠短 `exp` 自然过期或随 `Destroy` 立即失效，不设在线吊销列表；若需无损保留运行态并立即作废已外发凭据，由调用方组合 `Fork` 换新 `sandbox_id` 与 `Destroy` 旧沙箱完成）。
- **本机节点管理员（UDS `SO_PEERCRED`）**：经宿主机内核对端身份核验映射为节点管理员，独占宿主机本地制品导入、远端镜像显式预热与 Tag 刷新、`Image` 删除、节点排空（`Draining`）及全局健康与容量观测权限。

---

## 4. 系统不变量

1. **隔离先于可达，撤权先于切换**：实例在完成客户机卫生重置（墙上时钟校准、内核 CRNG 重播（须确认熵已完整注入且 `RNDRESEEDCRNG` 成功）、主机名重置，以及**复位继承自父内存的存量 `guest/agent` 工作负载会话与半开出站套接字**）、离线空 `netns` 就绪及 `silo-egress` 绑定确认前，不开放 `Admission Gate`。任何离开 `running` 的跃迁，必先关闭 `Admission Gate` 切断入站工作负载流并吊销出站绑定；收窄出站策略必由 `silo-egress` 即时切断不再获准的存量出站连接，无法证实隔离有效一律拒绝服务（Fail-Closed）。
2. **物理容量硬核算与短超时抢占**：节点算力（vCPU、内存）与磁盘安全水位由全部未达 `released` 的 `Instance` 及未物理删除的 `Image`/`Snapshot` 共同占用，仅在物理回收确认后归还账本。运行态分叉的私有内存映射文件、设备状态和配置按实际字节数计入 `instances.backing_bytes`，与可写卷一同持续计费至 `released`。`Standby Cache` 仅消费空闲容量（在 `Draining`、资源承压或前台竞争时自动停补）；前台供给额度不足时，按单实例短超时对 `starting | standby` 实例执行 `cgroup.kill` 与卷拆卸（个别实例卡在 `releasing` 超时则保留账本占用交后台收敛，立即跳选下一待命实例），确认 `released` 后再划拨额度。
3. **专属 cgroup 归属权威与未证实清退保留**：每个 `Instance` 运行于独占且永不复用的 `cgroup v2` 叶节点；热收养须同时核验专属 cgroup、持久化进程收据与 VMM 控制通道健康（不采信裸 PID 或客户机自报状态）。清退仅在确认专属 cgroup 零存活进程且挂载、套接字与 COW 卷均已移除（或宿主机 `boot_id` 更替）后才转入 `released`；内核不可中断阻塞时保持 `releasing` 持续占账本、禁止复用可写卷并由后台退避重试。
4. **状态源不可变与事务级引用完整性**：`ready` 态 `Image` 与 `Snapshot` 物理只读，所有 `Instance` 仅在单向派生的私有 COW 卷上运行。`Image` 导入全程在单次操作私有暂存目录并发推进（不跨网络拉取或解包持有全局目录锁），持久化 `importing` 记录并在产物 `fsync` 就绪后持短锁原子发布为 `ready`，失败或中断残留统一转 `deleting` 回收。在 `core` 单库事务内，存在非终结态 `Sandbox` 或未删除 `Snapshot` 引用的源对象拒绝显式 `Delete`（`Conflict`）；`Image` 转入 `deleting` 时同事务解绑指向该摘要的本地 OCI 引用索引并将其 `Standby Cache` 实例废止为 `releasing`，底层文件与无其他镜像引用的共享层在关联 `Instance` 全部 `released` 后物理回收。
5. **崩溃一致性与明确副作用边界**：跨物理副作用的跃迁在同一事务内先持久化基线 `state`、在途标记 `pending_op`、资源预留及绑定至 `Idempotency-Key` 的确定性 `target_id`，确认物理操作后再提交终态并清除 `pending_op`。在线 `Capture` 使用 `capturing` 快照记录持久化预留和目标，不写父沙箱的 `pending_op`。跨越首个不可逆业务副作用前的失败（含 `Standby Cache` 淘汰）干净回退并释放幂等键（`Retryable`）；越界后的中断或崩溃封存为 `OutcomeUnknown`，由收敛流程按物理事实推进至确定态。
6. **纯 vsock 受控出站、凭据零明文与同步审计**：微虚机零 L3 虚拟网卡（无 `virtio-net`/TAP 与宿主机客户机转发），所有受控出站唯一经 `virtio-vsock` 进入非特权 `silo-egress`，由声明式 `(allowed_hosts, SealedBlob)` 统一表达（`allowed_hosts` 为空即完全断网隔离，不设多出站模式分支）。外部凭据以 `silo-egress` 公钥信封加密为 `SealedBlob`。AES-GCM 附加认证数据按顺序拼接信封头和 `namespace` 的 UTF-8 字节，支持同域继承并拒绝跨域解封。客户机启动期仅固化公开 CA 与可选无害占位符，明文仅驻留 `silo-egress` 内存并限精确匹配主机名按 Header 覆写或占位符替换注入（禁止通配符）；每次出站放行与凭据注入均以脱敏审计同步写入宿主机本地日志流为前置条件，写入失败即拒流。

---

## 5. 核心操作语义

### 5.1 静态源管理（`Import` / `Capture` / `Delete`）
- **`Image` 获取、导入与删除（UDS `Import`/`Delete` 与 `Create` 按需拉取共用物化底座）**：本机管理员 UDS `Import` 接受宿主机本地 OCI 归档（`.tar` / `.tar.gz` / `.tar.zst`）、本地 `OCI Layout` 目录及远端 OCI Registry 引用（显式预热并强制向远端刷新本地引用索引至最新单平台 `digest`）；远程业务 `Create` 的按需拉取仅接受受宿主机 Registry 策略放行的远端 OCI 引用（严禁宿主机本地路径）。所有输入统一收敛至只读内容寻址 `OCI Layout` 中间表示，按规范化输入及解析出的单平台 Manifest `digest` 跨调用方合并并发等待（同时受全节点总并发拉取数、单 `namespace` 并发未命中拉取配额及硬容量账本暂存磁盘预扣约束；等待某次远端拉取的调用方全部取消时中止该在途拉取），分两阶段正交执行：
  1. **受控远端暂存（`Registry Fetcher`，驻留 `storage`）**：仅传输原始字节并严格核对 OCI Descriptor `(Size, SHA-256)`，**零解压、零 `tar` 解析**。由宿主机配置统一控权（支持开关 `Create` 按需拉取、限定允许的 Registry 域名/前缀白名单，默认强制公网 HTTPS 与 **DNS 解析后 IP 守卫（Post-DNS IP Guard）** 阻断环回/链路本地/云元数据/未授权私网段；可选挂载内网自建 Registry 白名单与**严格按精确主机名匹配、跨域名重定向自动剥离**的只读私有仓凭据文件，凭据绝不进入 `unpack` 或客户机），响应流受元数据字节上限、总压缩字节预算与**慢速滴流熔断（Slow-Drip Stall Guard，窗口吞吐低于阈值即主动断流返 `Unavailable`）**保护。按嵌套深度上限（`<= 3`）筛选多架构 OCI Index（剔除 `attestation-manifest` 并选定 `linux/<host_arch>`），先验 `Manifest` 与 `Config`（无匹配平台或架构失配立即返 `Incompatible`）；对宿主机 `layers/<diff_id>.erofs` 已密封存在的层直接克隆独立只读副本进入暂存区，**跳过远端重复下载与解压**。
  2. **离线降权物化（`silo-unpack`）**：在空 `netns`（彻底断网）、Landlock 文件沙箱与非特权身份下，对本地输入同样支持多架构 Index 筛选，原生解包裸 `tar`、`tar+gzip` 与**纯 Go 零 `cgo` 限窗 `zstd`（`tar+zstd` 层及 `.tar.zst` 归档，解码器初始化硬限制最大滑动窗口 `MaxWindowBytes` 防恶意帧头耗尽子进程内存）**，在解压总字节与条目数上限内流式双验压缩态 `Digest` 与解压态 `DiffID`，构建并合并 **4K 块对齐未压缩直读 EROFS** 层与启动包；产物 `fsync` 就绪后持短锁原子发布为 `ready`、更新本地引用索引并返回 `Image{digest}`（无引用时持久保留直至管理员显式 `Delete`）。
- **`Snapshot` 在线捕获（`Capture`）与删除**：对同 `namespace` 的 `running` 沙箱，在沙箱操作互斥锁下短暂阻塞新建流准入，驱动 `guest/agent` 执行 `FIFREEZE` 刷盘静默并暂停 VMM vCPU，物理封存可写盘、内存、设备状态、配置与兼容性指纹，解冻恢复父机后再提交 `ready` 状态；快照保留至调用方显式 `Delete`。

### 5.2 沙箱供给与分叉（`Create` / `Fork`）
- **创建（`Create`）**：`Image` 源支持裸单平台 `digest`（仅匹配本地已 `ready` 镜像，未命中返 `NotFound`）与远端 OCI 引用（`repo:tag` 或 `repo@sha256:...`；按 `IfNotPresent` 优先 0ms 命中本地引用索引，未命中且宿主机策略允许时**先于沙箱算力预留与租期 `TTL` 起算**完成按需拉取与物化，拉取阶段的瞬时失败零沙箱副作用返回 `Unavailable`）。解析出不可变单平台 `Image.digest` 后，一次性固化 `Sandbox.source`（归一化为该单平台 `digest`）、启动规格（`Shape`）、`Labels`、客户机初始进程环境（新建工作负载进程可由 `OpenSession` 帧按次传入 `env`/`cwd`/`user`）与生命周期策略（`TTL` / `on_expire` / `auto_renew` / `wake_on_access`），绑定初始 `(allowed_hosts, SealedBlob)`（`rev=1`）；命中匹配 `(Image.digest, shape)` 的 `Standby Cache` 时单向接管并解冻重置，未命中则冷启动。`Snapshot` 源前置校验同 `namespace` 归属、规格匹配与宿主机兼容性指纹后直接 COW 映射恢复。
- **分叉（`Fork`）**：以同 `namespace` 内 `running` 或 `paused` 的 `Sandbox` 为源一步派生子 `Sandbox(rev=1)`，**不生成持久化 `Snapshot`**：
  - 前置预留子沙箱容量，`running` 分叉额外按内存规格预扣磁盘空间，预扣不足时返回 `Exhausted` 且不触碰父机。短暂冻结运行态父机，克隆可写盘并将机器状态保存至子实例私有目录，立即恢复父机（`revision`、活跃连接与租期不变）。启动子机前按实际文件大小结算，差额不足则回滚子机。`paused` 父沙箱直接从内部休眠快照 COW 派生，**不唤醒父沙箱**。
  - 子沙箱锁定父规格，继承分支点磁盘与内存进程态，默认继承父初始环境、生命周期策略、出站 `allowed_hosts` 与 `SealedBlob`（支持请求显式覆盖或清空）；分配新 `sandbox_id`、新专属 `Instance` 与**全新独立起算的租期 `TTL`**，`Labels` 取请求传入值。

### 5.3 运行期控制（`Renew` / `SetEgress` / `Pause` / `Resume` / `Destroy`）
所有针对既有 `Sandbox` 的控制面变更均支持**可选乐观并发前置条件 `expected_revision`**（传入非零值且与当前 `Sandbox.revision` 不一致时，零副作用返回 `Conflict`），并在持久化提交时推进 `revision+1`：
- **续期（`Renew`）**：仅限未过期的 `running` 或 `paused` 沙箱。使用请求中的正整数 `ttl_seconds` 更新续期窗口，将到期时间重设为当前时间加该窗口，保留原有策略、运行态和活跃连接。
- **出站策略与凭据热更新（`SetEgress`）**：纯宿主机侧原子替换 `(allowed_hosts, SealedBlob)`，不触碰客户机环境、不重启微虚机、不中断活跃入站 `OpenSession`/`OpenPort` 连接。对 `running` 沙箱经本地 IPC 原子切换 `silo-egress` 内存表（下一出站请求即刻生效，并由 `silo-egress` 即时切断不再满足新白名单或已移除凭据的存量**出站**连接）；对 `paused` 沙箱保留内部休眠快照并持久化新策略，待下次 `Resume` 绑定生效。
- **休眠（`Pause`）、恢复（`Resume`）与终结（`failed` / `Destroy`）**：`Pause` 封存内部休眠快照并释放 `Instance`；`Resume` 在新 `Instance` 上映射恢复后解除内部休眠快照持有。底层 VMM 意外退出或不可恢复中止置 `failed`；`Destroy` 对任意非 `destroyed` 态幂等释放全部活跃载体与休眠快照。

### 5.4 工作负载接入（`OpenSession` / `OpenPort`）
- 提供面向 `exec`/`pty`/`fs` 结构化帧的多路复用受管会话 **`OpenSession`** 与面向沙箱内部 TCP 端口的原始字节流 **`OpenPort`**：
  - **会话语义**：`fs_write` 在完整上传后原子替换目标文件。SDK 的 `fs_read` 长度缺省或为零时从指定偏移读到文件末尾。`fs_rm` 显式传递递归标志。`proc_logs` 读取已缓存的进程输出，`proc_attach` 先回放缓冲区再持续接收输出。
  - **准入授票与流桥接分离**：`api` 验签并核验 `Capability` 的动作与资源范围，`core` 检查 `namespace`、`Admission Gate`（`open(instance_id)`）与有效租期，在活跃连接组登记撤销句柄并返回宿主机 `Workload` vsock 端点，由 `api` 传输层直连桥接字节流（数据流不穿过 `core`）；`auto_renew` 访问按节流窗口落库刷新租期（落库时推进 `revision+1`）。
  - **按需唤醒（`wake_on_access`）**：访问未到期 `paused` 沙箱且策略与 `Capability` 均允许唤醒时，`core` 按沙箱合并并发唤醒执行一次 `Resume` 后放行建流。

### 5.5 崩溃恢复与周期回收
- **启动收敛（先于监听服务，初始准入全关）**：清理暂存产物；未决越界幂等记录标为 `OutcomeUnknown`；按专属 cgroup、收据与 `pending_op` 对账——`running`（`pending_op=none`）且核验一致的实例重绑 `silo-egress` 热收养；基线为 `paused` 且内部休眠快照完好、仅中断于未提交唤醒或离线恢复的清退半成品 `Instance` 后无损回退 `paused`；清理全部未越界的幂等预留，将中断残留的 `importing` 镜像与未完成的 `capturing` 快照统一标为 `deleting`。中断的 `creating` 和待销毁沙箱收敛至 `destroyed`，其余无法确认安全运行或恢复的非终态沙箱转入 `failed`。残留 `Standby Cache` 与 `releasing` 实例按专属 cgroup 推进清退。
- **周期收敛**：按到期策略（`pause` 或 `destroy`，`failed` 统一归 `destroyed`）处理到期沙箱；退避重试滞留 `releasing` 实例（长期滞留告警）；按 `Image` 供给热度动态补齐与 LRU/TTL 淘汰 `Standby Cache`（`Draining` 时拒绝新供给导入并清空缓存）；对 `deleting` 且关联 `Instance` 全部 `released` 的源对象物理回收存储文件。

---

## 6. 系统拓扑、信任域与组件边界

### 6.1 进程隔离与五层信任域
1. **主控守护进程（`silo`）**：独占持久化状态库 `store` 与宿主机编排特权，内聚 `api`、`core`、`storage`、`runtime`。
2. **离线降权镜像物化子进程（`unpack` worker）**：在彻底断网（空 `netns`）与受限文件系统沙箱中解析外部不可信 OCI 布局/归档（含限窗 `zstd` 解码）并构建未压缩直读 EROFS，物理隔离网络拉取面与归档/压缩解析攻击面。
3. **非特权出站与凭据进程（`silo-egress`）**：独立低权限进程，独占 `SealedBlob` 私钥与 MITM CA 私钥，无宿主机内核特权与 `store` 访问权；经 `silo` 移交出站 vsock 端点并由本地受控 IPC 驱动绑定与吊销。
4. **每实例降权 VMM 隔离域（`cloud-hypervisor`）**：独占叶 `cgroup v2`、离线空 `netns`、独立 `mntns`、jail/seccomp 与非特权 UID，无虚拟网卡，封死潜在虚拟化逃逸。
5. **不可信客户机域（MicroVM `guest`）**：运行 `guest/init`（PID 1）挂载根文件系统后执行 systemd，由 systemd 启动并监管 `guest/agent`，仅经端口物理隔离的 `virtio-vsock` 暴露 `Control`、`Workload` 与出站代理通道。

### 6.2 组件职责与禁止边界

| 组件 | 所在域 | 核心职责 | 严格禁止边界 |
|---|---|---|---|
| **`core`** | `silo` 进程内 | 领域状态机、`pending_op`/`revision`（OCC/CAS）、`Standby Cache` 与抢占、硬容量账本、事务级引用保护与 GC、`Admission Gate` 授票与断流、幂等与收敛。 | 唯一允许读写 `store`；不对外暴露 `Instance`/缓存，不存明文凭据，**不转发工作负载或出站字节流**。 |
| **`storage`** | `silo` 进程内 | 受控远端 OCI Registry 原始 Blob 暂存（Post-DNS IP 守卫、滴流熔断、已密封 `DiffID` 层跳过下载）、调度离线 `unpack` 子进程构建直读 EROFS、内容寻址层管理、快照封存校验、reflink COW 卷派生与目录清理。 | 无持久化状态（禁访 `store`），网络拉取侧禁做解压与 `tar` 解析，不参与引用或容量决策。 |
| **`runtime`** | `silo` 进程内 | Cloud Hypervisor 托管、jail/seccomp/UID 降权、专属 `cgroup v2` 与空 `netns`、vsock 端点锚定移交、`Control` 握手、存活观测与 cgroup 强杀清退。 | 无持久化状态，不设多 VMM 抽象，不配虚拟网卡或 L3 转发，不触碰凭据真值，不凭裸 PID 杀进程。 |
| **`egress`** | `silo-egress` 进程 | 信封私钥与 CA 私钥保管、每沙箱 vsock 出站代理、域名白名单与 DNS 解析后 IP 守卫（防私网/元数据/Rebinding）、精确主机名凭据注入、本地同步审计。 | 无宿主机内核特权，禁访 `store`，禁通配符凭据注入，不提供在线日志查询库。 |
| **`guest`** | 微虚机内部 | `init` 挂载 EROFS+COW 根后将控制权交给 systemd；`agent` 分离承载 `Control`（卫生重置、`FIFREEZE` 静默）与 `Workload`（`OpenSession` / `OpenPort`）。 | 无宿主机权威，无虚拟网卡与真实凭据，`Workload` 不可触达 `Control`。 |
| **`api`** | `silo` 进程内 | TCP `Capability` 与 UDS `SO_PEERCRED` 接入、认证校验、向 `core` 传递幂等键、凭 `core` 授票直连桥接 `Workload` vsock 字节流、错误映射与脱敏。 | 无业务持久化状态，不暴露缓存控制，不承载 Preview 反代或第三方有状态兼容会话。 |

### 6.3 依赖方向与跨边界通道
- **宿主机装配**：`cmd/silo` 负责配置解析、组件创建和两个子进程的自重入入口。`silo-vmm` 使用 `kvm` 组，`silo-unpack` 在空网络命名空间中解析镜像，`silo-egress` 使用独立身份。数据库、制品目录及可选只读 Registry 凭据文件仅限主控访问。实例运行目录独立落盘，避免快照内存文件写入 tmpfs 耗尽 VMM 的内存限额。目录和套接字权限见 [宿主机部署说明](deploy/host/README.md)。
- **进程内控制链**：`外部调用方 / 外置网关 / 本机节点代理` → `api` → `core` → `store` / `storage` / `runtime`（严禁反向依赖，`storage` / `runtime` / `egress` 互不直连；`storage` 与 `egress` 仅共享无持久化状态、零业务依赖的 `netguard` 叶子模块以统一 Post-DNS IP 分类与已验证 IP 直连拨号机制）。
- **跨隔离域通道**：`storage` → `unpack` 子进程；`core` → `silo-egress`（本地 IPC，`runtime` 锚定移交 vsock）；`runtime` ↔ `cloud-hypervisor` / `guest Control vsock`；`api` ↔ `guest Workload vsock`（经 `core` 授票后直连桥接）；`guest` ↔ `silo-egress`（出站代理 vsock）。

---

## 7. 错误模型、脱敏与恢复契约

### 7.1 结果分离与出口脱敏
- 客户机内进程非零退出码、目标端口未监听或客户机路径不存在均属工作负载流内业务状态，不映射为引擎资源 `NotFound` 或节点 `Unavailable`。
- 对外错误响应与出站审计统一剥离真实凭据值、认证头（`Authorization`/`Cookie`）、完整上游 URL/Query、宿主机私有路径、存储语句与堆栈；内部诊断按 `(op, namespace, sandbox_id, instance_id, revision, cause)` 结构化归因。

### 7.2 副作用与恢复三态
所有跨越 `api` 边界的引擎错误均携带**稳定错误类别码**与**显式三态恢复属性**（同 `(namespace, Idempotency-Key)` 相同请求体并发到达时由 `core` 在进程内合并等待同一执行结果）：
1. **`Retryable`（零业务副作用）**：失败发生在首个不可逆业务副作用之前（含 `Standby Cache` 淘汰），可携原请求与原 `Idempotency-Key` 自动退避重试或改派节点。
2. **`NonRetryable`（确定性拒绝）**：零业务副作用，但原样重发必然再次失败，须修正输入、刷新凭据或重读状态后再决策。
3. **`OutcomeUnknown`（副作用未知）**：越过不可逆物理副作用边界后超时或中断，严禁换新键盲目重放，须凭同一 `Idempotency-Key`（返回收敛结果或预绑定 `target_id`）或按 `target_id` 查询真实状态后再补偿。

### 7.3 规范错误类别

| 错误类别 | 语义与触发条件 | 恢复属性 | 调用方恢复约定 |
|---|---|---|---|
| `InvalidInput` | 参数非法、规格越界、密文/策略格式错误、非法镜像引用/压缩帧/摘要或违反宿主机 Registry 策略/网络白名单的目标引用 | `NonRetryable` | 修正请求内容后再发起。 |
| `Unauthenticated` | 缺失凭据、签名无效或 `Capability` 已过期 | `NonRetryable` | 获取有效 `Capability` 后发起。 |
| `Forbidden` | 缺少对应细粒度授权（如凭受限 `Capability` 越权调用、凭禁唤醒凭据触发唤醒、非本机管理员访问 UDS，或上游 Registry 拒绝宿主机拉取凭据） | `NonRetryable` | 权限不足或需修正宿主机 Registry 凭据，停止重试。 |
| `NotFound` | 目标资源（或远端 Registry 镜像/标签）不存在，或归属其他 `namespace` | `NonRetryable` | 目标不可达（反枚举）。 |
| `Conflict` | 当前状态不允许跃迁（如操作 `failed`/`destroyed` 沙箱、删除仍被引用的 `Image`/`Snapshot`）、`expected_revision` CAS 前置条件失配，或同幂等键绑定了不同请求体 | `NonRetryable` | 读取最新状态（及最新 `revision`）后再决策（幂等键冲突需换新键）。 |
| `Incompatible` | 镜像（或多架构 Index）无匹配当前节点的 `linux/<arch>` 产物，或 `Snapshot` 兼容性指纹与当前节点失配 | `NonRetryable` | 更换匹配架构镜像，或从 `Image` 冷建/路由至兼容节点。 |
| `Exhausted` | 短超时同步抢占 `Standby Cache` 后节点硬容量账本仍不足 | `Retryable` | 退避重试、缩减规格或改派其他节点。 |
| `Unavailable` | 节点处于 `Draining`，或越过副作用边界前的瞬时故障（镜像拉取抖动、拉取并发配额等待超时、准入锁等待超时） | `Retryable` | 携原 `Idempotency-Key` 退避重试或切流其他节点。 |
| `OutcomeUnknown` | 越过不可逆物理副作用边界后超时、断连、崩溃或宿主机状态观测不确定 | `OutcomeUnknown` | 禁换新键重放；凭原 `Idempotency-Key` 或 `target_id` 查询收敛结果后再补偿。 |
| `Internal` | 未越过副作用边界的未预期内部故障 | `NonRetryable` | 仅返回脱敏错误码与追踪标识，不盲目重试。 |
