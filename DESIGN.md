# Silo Design

Silo 是一个单节点 Agent Sandbox 引擎：在单台 Linux 宿主机上为不可信代码与 AI Agent 提供毫秒级供给、可休眠/快照/分叉、可实时接入工作负载且零明文凭据暴露的微虚机（MicroVM）计算环境。

---

## 1. 系统定位与边界

### 1.1 作用域与归属模型
- **无状态命名空间（`namespace`）**：节点不维护多租户账户体系或商业配额表；系统内所有持久化业务资源（`Sandbox`、`Snapshot` 及私有 `WarmPool`）均在创建时绑定不可伪造、不可变更的 `namespace`（由协议边界验证签名 `Capability` 后提取，本机运维主体映射为节点管理员）。
- **元数据与授权分离**：用户可读写 `Labels` 仅承载检索与编排元数据，不参与权限、资源隔离或生命周期判定。

### 1.2 系统外边界
以下能力位于核心引擎之外，通过公开协议与引擎协作：
- **基础设施与多机编排**：VMM 自身实现（消费 Cloud Hypervisor / Firecracker）、容器编排（CRI/Pod/Service Mesh）、通用镜像构建器（Dockerfile/BuildKit）、多节点集群调度、跨机迁移、跨节点镜像/快照分发、全局 IAM 与计费。
- **弹性容量策略（Autoscaler / 调度器）**：流量预测与预热水位决策位于引擎外；外部系统仅向引擎声明期望的 `WarmPool` 目标水位，实例补齐、冻结待命、低优抢占与创建接管由引擎内部闭环。
- **边缘接入网关与协议生态（Preview 反向代理、E2B 兼容层等）**：泛域名路由、HTTP Cookie/CORS 隔离、WebSocket 代理及第三方协议的有状态会话翻译均作为独立非特权网关运行在引擎外，底层消费引擎的控制接口与带授权语义的 `OpenStream` / `OpenPort` 流原语。

---

## 2. 领域模型与生命周期

Silo 的持久化领域模型由 **四类核心对象** 构成，辅以区分授权代数的 **`generation`** 与运行态**准入控制**：

| 领域对象 | 核心语义 | 状态演进 | 可见性 |
|---|---|---|---|
| **`Image` & `Snapshot`** | 作为派生源的不可变静态环境与不可变机器状态 | `importing \| capturing -> ready -> deleting`（失去全部 `Sandbox`、`WarmPool`、未释放 `Instance` 与有效 `Lease` 引用后回收） | 公开资源 |
| **`Sandbox`** | 归属特定 `namespace` 的逻辑计算环境，持有配置、凭据密文、租约与代数 `generation` | `creating -> running <-> paused -> destroyed`（重配/重启经未确认过渡态，物理状态不确定时转入 `quarantined`） | 公开聚合根 |
| **`WarmPool`** | 针对特定源对象与启动规格声明的待命供给池（best-effort `target`） | `active -> deleting`（全局共享公共池或绑定单一 `namespace` 的私有快照池，受池管理权限控制） | 公开供给资源 |
| **`Instance`** | 承载单次微虚机执行的宿主机物理载体（私有 COW 卷、内核隔离环境、VMM 进程收据及算力/磁盘占用） | `starting -> standby \| active -> releasing -> released`（物理状态不确定时转入 `quarantined`，经运维 `purge` 后转 `released`） | 引擎内部载体（对外隐藏） |

### 模型关系与运行态语义
1. **`Instance` 归属与单向流转（`WarmPool -> Sandbox -> released`）**：
   - 每个 `Instance` 自诞生起即明确归属于某个 `WarmPool`（`standby`）或某个 `Sandbox`，不存在无主实例。
   - 待命 `Instance` 被接管划归 `Sandbox` 的转移**严格单向不可逆**；无论后续激活失败或立即销毁，均直接进入 `releasing` 或 `quarantined`，永不退回 `WarmPool`。
   - 同一 `Sandbox` 任意时刻至多绑定 1 个生效中的 `Instance`；在休眠、重启替换或销毁后，尚未完成物理清退或处于 `quarantined` 的历史 `Instance` 可并存，并持续占用节点容量账本。
2. **授权代数（`generation`）与运行态准入分离**：
   - **`generation`**：`Sandbox` 的持久化单调递增版本号，标识一套生效的运行授权与执行实例上下文。`Create` / `Fork` 初始为 `1`，`Resume` / `Restart` 及变更了安全授权的 `Reconfigure` 递增 `1`；纯租约/`Labels` 更新以及守护进程热重启收养未变更的存活实例时保持 `generation` 不变，既有合法 `Capability` 继续有效。
   - **运行态准入**：`generation` 表达版本，运行态准入表达该版本当前是否开放访问。同一 `running` 态与 `generation` 下，准入在在线快照静默期限制新写流，在重配切换期或守护进程重启尚未完成物理核验与出站重绑前保持关闭。每个 `Sandbox` 至多拥有一个绑定确切 `(instance_id, generation)` 的开放准入上下文，统一追踪活跃工作负载流并在撤销时同步切断连接。
3. **`Image` 与 `Snapshot` 的职责分工**：
   - `Image` 表示从 OCI 产物导入的只读根文件系统（EROFS）、启动包（`kernel/init`）与默认环境元数据（`ENV`/`WORKDIR`/`USER`）。
   - `Snapshot` 是系统内唯一的机器状态快照表示（仅冻结可写层磁盘增量，或包含 `memory + device + disk` 及 VMM/内核/CPU 兼容性指纹）；预构建模板、在线检查点、休眠现场与重启磁盘交接均统一表示为 `Snapshot`，通过内容形态、`Labels` 与 `Lease` 区分保留策略。
4. **操作与模型状态映射**：

| 操作 | `Sandbox` / `WarmPool` | `Image` / `Snapshot` | `Instance` | 访问准入与出站授权 |
|---|---|---|---|---|
| **热池收敛（`WarmPool`）** | 声明/更新期望水位 `target` | 建立只读引用并派生 COW 卷 | 利用空闲容量维持冻结待命 `standby` 实例，超额或被抢占时销毁释放 | 关闭（零外部网络、零凭据、VMM 冻结） |
| **创建（`Create`）** | 新建 `Sandbox` 并绑定 `namespace`（`gen=1`） | 沿用热池源引用，或建立只读引用并派生 | 将匹配的 `standby` 实例单向划归 `Sandbox`，未命中则新建 | 解冻/卫生重置与出站绑定确认后开放（`gen=1`） |
| **续租 / 元数据（`Renew`）** | 更新租约策略或 `Labels`（`gen` 不变） | 不变 | 原位不变 | 保持开放，不断流 |
| **重配（`Reconfigure`）** | 保留内存与后台进程（授权变更推进 `gen+1`） | 不变（保留 `paused` 内存快照） | 复用当前 `Instance`（不触发重启） | 授权变更时先关闭断流撤权，确认后开放（`gen+1`） |
| **重启（`Restart`）** | 保留身份与磁盘，丢弃内存与进程态（`gen+1`，可换规格） | 经仅磁盘 `Snapshot` 中转派生，完成后解除临时引用 | 停止释放旧 `Instance`，按目标规格新建 `Instance` | 立即关闭断流撤权，新实例就绪后开放（`gen+1`） |
| **在线快照（`Snapshot`）** | 保持 `running`（`gen` 不变） | 封存生成新 `Snapshot` | 短暂暂停捕获后继续运行 | 静默期阻塞新写流，捕获后恢复开放 |
| **休眠（`Pause`）** | 转入 `paused`，持有休眠快照引用 | 封存并绑定新 `Snapshot` | 释放销毁（`releasing -> released`） | 立即关闭断流并吊销出站授权 |
| **恢复（`Resume`）** | 从 `paused` 转回 `running`（`gen+1`） | 从休眠 `Snapshot` 派生，成功后解除休眠引用 | 新建 `Instance` | 卫生重置与出站绑定确认后开放（`gen+1`） |
| **分叉（`Fork`）** | 新建独立子 `Sandbox`（`gen=1`） | 共享源 `Snapshot` 只读引用并派生 | 为子沙箱新建 `Instance` | 卫生重置与出站绑定确认后开放（`gen=1`） |
| **销毁（`Destroy`）** | 转入 `destroyed` 并解除休眠快照引用 | 引用随 `Sandbox` 与 `Instance` 释放而解除 | 释放销毁（不确定故障转入 `quarantined`） | 立即关闭断流并吊销出站授权 |

---

## 3. 系统不变量

1. **隔离先于可达，撤权先于切换**：
   - 实例在完成客户机卫生初始化（含快照恢复或热池解冻后的墙上时钟校准、内核 RNG 熵池重播、主机名与网络身份重置）、宿主机网络隔离就绪及出站凭据绑定确认前，不开放工作负载准入，亦不产生外部网络通信。
   - 任何推进 `generation` 或离开 `running` 态的跃迁，均在变更物理状态或策略前先关闭准入、切断活跃工作负载连接并吊销出站绑定。无法证实隔离有效的实例一律拒绝服务（Fail-Closed）。
2. **物理容量硬核算与业务优先**：
   - 节点算力（vCPU、内存）与磁盘安全水位由全部未达 `released` 终态的 `Instance`（含 `starting`、`standby`、`active`、`releasing` 与 `quarantined`）及全部在途或就绪的 `Image`/`Snapshot` 共同占用；仅在物理资源确认回收后才归还账本额度。
   - `WarmPool.target` 仅消费空闲剩余容量；真实业务供给在额度不足时优先抢占未交付的 `standby` 实例，且资源承压或存在在途业务供给时抑制热池补充。
3. **物理事实权威与不确定即隔离**：
   - 宿主机 `Instance` 的存活与身份仅以持久化进程收据和内核 cgroup 归属为准，不采信裸 PID 或不可信客户机自报状态。
   - 当收据损坏、PID 复用无法证伪或系统观测出现不确定结果时，系统不将其折算为“已退出”，而是将该 `Instance` 及当前关联的 `Sandbox` 封存为 `quarantined`，保留现场与容量占用直至本机运维显式审计清理。
4. **状态源不可变与引用完整性**：
   - 处于 `ready` 态的 `Image` 与 `Snapshot` 物理只读不可变；所有 `Instance` 仅在各自单向派生的 COW 可写卷上运行，写入绝不回染共享源。
   - 凡被非终态 `Sandbox`、`WarmPool`、未释放 `Instance` 或有效 `Lease` 引用的存储对象均受引用保护，不可转入 `deleting` 或被回收。
5. **崩溃一致性与明确副作用边界**：
   - 跨宿主机物理副作用的状态跃迁均先持久化过渡态与资源预留，待外部物理操作确认后再提交终态。
   - 未跨越首个不可逆物理副作用前的失败可干净回退并释放幂等键；越过副作用边界后发生的超时、中断或进程崩溃一律将幂等记录封存为结果未知（`OutcomeUnknown`），禁止自动重放，由收敛流程依据物理事实推进至确定态或 `quarantined`。
6. **凭据零明文跨境与同步审计**：
   - 外部凭据以非特权 `silo-egress` 进程的公钥做信封加密（`SealedBlob`）：控制面仅持久化密文块，微虚机内仅注入无敏感语义的占位符与公开 CA 证书，明文仅存在于 `silo-egress` 内存中且仅对精确匹配的授权主机名注入（不支持通配符域名注入）。
   - 出站放行与凭据注入均以脱敏审计记录同步落盘为前置条件，审计写入失败立即拒绝请求。

---

## 4. 核心操作语义

### 4.1 声明式预热池与创建（`WarmPool` / `Create`）
- **预热池（`WarmPool`）**：写操作受池管理权限（专用管理 `Capability` 或本机运维通道）保护。基于公共 `Image`（或公开 `Snapshot`）的热池可声明为全局共享，供任意 `namespace` 创建时接管；基于私有 `Snapshot` 的热池锁定所属 `namespace`，仅限同作用域接管。待命实例采用**冻结待命**语义——`Image` 源在全拒绝网络与零凭据下启动至 `guest/agent` 就绪握手后立即冻结 VMM vCPU，`Snapshot` 源加载机器状态后直接保持 VMM 冻结进入 `standby`，待命期零 CPU 消耗且内部状态不随时间漂移。
- **创建（`Create`）**：支持从 `Image` 或 `Snapshot` 创建。若存在作用域可见、源对象与启动规格及兼容性指纹均匹配的 `standby` 实例，则原子将其归属单向划归新 `Sandbox(gen=1)`，解冻后执行完整卫生重置并绑定策略与 `SealedBlob`；未命中时新建 `Instance`（剩余容量不足则立即无等待强杀回收低优 `standby` 实例腾出额度）。激活就绪后提交 `running` 并开放准入。

### 4.2 续租、热重配与显式重启（`Renew` / `Reconfigure` / `Restart`）
配置的生效范围与沙箱四层状态（身份 / 持久化磁盘 / 内存与后台进程 / 活跃连接）的保留承诺严格对应：
- **续租与元数据（`Renew`）**：更新租约策略（`TTL` / `on_expire` / `auto_renew` / `wake_on_access`）或 `Labels`，保持身份、磁盘、内存进程与活跃连接全部不变，不推进 `generation`。
- **在线热重配（`Reconfigure`）**：更新出站策略、`SealedBlob` 凭据或后续新建进程的默认执行参数（`ENV`/`WORKDIR`/`USER`）。保留机器内存执行态与独立后台（detached）进程，不替换 `Instance`，也不丢弃 `paused` 沙箱的内存快照；若请求包含 vCPU/内存等启动规格变更则无副作用前置拒绝。涉及安全授权变更时推进 `generation`，先关闭准入切断现有连接（绑定在连接上的前台流式调用随之结束）并吊销旧出站绑定，经未确认过渡态完成新授权激活后再开放新代准入。
- **显式重启（`Restart`）**：保留 `Sandbox` 身份与可写磁盘数据，显式丢弃内存与全部进程状态，替换 `Instance`（支持原规格重启或应用新启动规格）并推进 `generation`。升配时先预留净增容量差额（不足则无损拒绝）；对 `running` 沙箱，关闭准入与出站授权后限时尝试客户机静默（客户机卡死无响应不阻塞停止流程），**仅在确认旧 `Instance` 完全退出后**将其可写卷封存为仅磁盘 `Snapshot` 交由 `Sandbox` 持有，再派生启动新 `Instance`（对 `paused` 沙箱则忽略原休眠快照的内存部分，仅从其磁盘层派生新 `Instance`）。若旧 `Instance` 停止结果不确定，禁止封存或复用其磁盘以防双写损坏，直接转入 `quarantined`；若封盘完成后新实例启动失败，磁盘快照继续留在 `Sandbox` 名下（降级为仅磁盘 `paused` 态），保证磁盘数据不丢失。

### 4.3 快照、休眠、恢复与分叉（`Snapshot` / `Pause` / `Resume` / `Fork`）
- **在线快照（`Snapshot`）与休眠（`Pause`）**：`Snapshot` 在准入层阻塞新写流（`Pause` 直接关闭准入断流并吊销出站授权），驱动客户机 `quiesce` 刷盘静默后暂停 VMM 捕获机器状态与磁盘增量，经完整性与兼容性指纹校验后原子封存为 `ready` `Snapshot`。`Snapshot` 随后恢复实例运行；`Pause` 则将 `Sandbox` 置为持有该快照引用的 `paused` 态，并释放原 `Instance` 回收算力。
- **恢复（`Resume`）与分叉（`Fork`）**：校验源 `Snapshot` 就绪与硬件/VMM 兼容性后分配新 `Instance`（`Resume` 将既有 `paused` 沙箱推进至 `generation+1` 并在成功后解除休眠快照持有，`Fork` 创建独立子 `Sandbox` 且 `gen=1`），COW 派生磁盘与内存映射恢复运行，完成客户机时钟/RNG/身份卫生重置与出站绑定后开放准入。

### 4.4 销毁（`Destroy`）
- 幂等终结 `Sandbox`：关闭准入切断活跃连接并吊销出站授权，解除休眠快照引用，将 `Sandbox` 置为 `destroyed` 并回收关联 `Instance`（若实例物理清理状态不确定，该 `Instance` 转入 `quarantined` 继续保留容量账本占用，直至运维清理）。

### 4.5 工作负载接入（`OpenStream` / `OpenPort`）
- 系统提供面向结构化操作（`exec`/`fs`）的多路复用流 `OpenStream` 与面向沙箱内部端口的原始字节流 `OpenPort`：
  - **运行态准入**：针对 `running` 沙箱直接核验内存准入开放态、调用方 `namespace`/Capability、有效租约与匹配 `generation`，将连接纳入该代活跃连接组；底层 VMM 意外退出或代数切换时即时触发关闭断流。启用 `auto_renew` 且携带续租权限的访问按节流窗口推进租约到期时间。
  - **按需唤醒（`wake_on_access`）**：访问未过期的 `paused` 沙箱且沙箱策略与调用方 `Capability` 均允许唤醒时，系统按沙箱合并并发唤醒请求，执行一次完整 `Resume` 后放行建流；代数推进或沙箱销毁后，绑定旧 `generation` 的受限端口 `Capability` 自动失效。

### 4.6 崩溃恢复与资源回收
- **启动收敛（先于对外服务监听，初始准入全关闭）**：清理未完成导入或捕获的暂存产物；将越过副作用边界的未决幂等记录标记为 `OutcomeUnknown`；依据宿主机物理收据全量核对未释放 `Instance`——归属已确认 `running` `Sandbox` 且存活一致的实例在保持原 `generation` 不变的前提下重绑 `silo-egress` 并恢复开放准入（透明热收养）；待命 `standby`、`releasing` 及未完成首次激活的实例推进物理清理；中断于未确认过渡态或观测不确定的对象封存为 `quarantined`。
- **周期收敛与垃圾回收**：运行期按到期策略（`pause` 或 `destroy`）处理到期租约；在空闲容量充裕且无业务竞争时维持 `WarmPool` 水位；自动回收无 `Sandbox`、无 `WarmPool`、无未释放 `Instance` 且无有效 `Lease` 引用的 `Image`、`Snapshot` 与孤立存储层。

---

## 5. 系统拓扑、信任域与组件边界

### 5.1 进程与信任域
1. **主控守护进程（`silo`）**：独占节点状态存储与数据目录元数据，承载协议接入、核心领域状态协调与宿主机隔离调度。
2. **低权限镜像物化进程（Unpack Worker）**：在降权隔离上下文中解包外部 OCI 归档并构建只读 EROFS 文件系统，将不可信归档解析与主控特权域隔离。
3. **非特权出站与凭据进程（`silo-egress`）**：独立低权限 OS 进程，独占信封解密私钥与 MITM CA 私钥，无宿主机内核管理特权、无控制面状态库访问权，仅通过受控本地 IPC 接收绑定与吊销指令。
4. **不可信客户机域（MicroVM `guest`）**：运行 `guest/init`（PID 1）与 `guest/agent`，经端口物理隔离的 vsock `Control` 通道与 `Workload` 通道同宿主机通信；客户机侧一切输出均视为不可信输入。

### 5.2 组件职责划分

| 组件 | 性质 | 核心职责 | 边界约束 |
|---|---|---|---|
| **`sandbox`** | 核心状态域 | `Sandbox` 生命周期与 `generation` 演进、声明式 `WarmPool` 水位收敛与抢占、`Instance` 状态与节点硬容量账本、运行态准入控制与连接驱逐、幂等记录、启动与周期收敛。 | 不对外暴露 `Instance`，不存储明文凭据，不承载 L7 代理转发。 |
| **`storage`** | 核心状态域 | `Image` 与 `Snapshot` 生命周期、按 `diff_id` 复用的内容寻址层缓存、低权限 OCI 物化、面向 `Instance` 的 COW 可写卷派生与回收、基于持久引用图的垃圾回收。 | 不参与 VMM 进程控制、沙箱租约策略或跨节点分发。 |
| **`egress`** | 核心状态域（`silo-egress`） | 信封私钥与 MITM CA 私钥保管、每沙箱隔离出站代理端点、域名白名单与 DNS 解析后 IP 守卫（阻断私网/环回/云元数据地址及 DNS Rebinding）、精确主机名凭据注入、同步落盘审计。 | 不持有宿主机特权，不访问控制面状态库，不支持通配符凭据注入或降级放通。 |
| **`runtime`** | 宿主机执行机制 | 基于冻结的 `Instance` 描述符执行 VMM 进程托管、jail/seccomp/降权 UID、cgroup v2 限额、挂载与默认全拒绝网络命名空间隔离、基于收据与 `pidfd` 的物理存活观测与退出通知、隔离区现场诊断与安全清理（cgroups 仍存活进程时拒绝非强制清理）。 | 无持久化状态，无业务重试决策，不接触凭据真值，不凭裸 PID 操作宿主机进程。 |
| **`guest`** | 客户机内执行机制 | `init` 挂载只读下层 + COW 上层根文件系统、收割僵尸进程并守护 `agent`；`agent` 分离承载 `Control`（激活、卫生重置、静默刷盘）与 `Workload`（进程/PTY、文件、端口流转发）。 | 无宿主机状态或配额权威，不接触真实外部凭据，`Workload` 流量不可触达 `Control` 通道。 |
| **`api`** | 协议接入边界 | 承载原生控制与多路复用流协议（TCP `Capability` 接入与本机 UDS `SO_PEERCRED` 运维接入）、身份认证与 `Principal(namespace, capabilities)` 提取、请求校验、错误语义映射与出口统一脱敏。 | 无业务持久化状态，不承载热池策略、HTTP Preview 反代或第三方有状态兼容会话。 |

### 5.3 组件依赖方向
- **调用拓扑**：
  - `外部调用方 / 外置网关 / 外置弹性控制器` → `api` → `sandbox` / `storage`
  - `sandbox` → `storage` / `runtime` / `egress` / `guest` / `store`
  - `storage` → `store` / 低权限物化进程 / 本地 COW 文件系统
  - `guest` ↔ `egress`（受控隔离出站端点）
- **隔离约束**：内部组件不反向依赖 `api`；`runtime`、`egress`、`guest` 均不访问控制面状态库 `store`，且 `runtime` 与 `egress` 互不直连。

---

## 6. 外部错误、脱敏与重试契约

### 6.1 边界脱敏与可观测上下文
- 对外响应与审计日志统一剥离真实凭据值、HTTP `Authorization`/`Cookie` 头、完整上游 URL/Query、宿主机私有路径、内部存储语句与堆栈信息。
- 内部结构化诊断上下文以 `(op, namespace, sandbox_id, instance_id, generation, cause)` 唯一标识一次状态跃迁或故障现场。

### 6.2 错误类别与重试语义

| 错误类别 | 语义与触发条件 | HTTP / RPC 映射 | 可重试性 | 调用方行为约定 |
|---|---|---|---|---|
| `InvalidInput` | 参数非法、规格越界、策略格式错误或请求不被当前操作允许（如向 `Reconfigure` 提交启动规格变更） | `400` / `InvalidArgument` | 不可重试 | 修正请求后再发起。 |
| `Unauthenticated` | 缺失凭据、签名无效或 `Capability` 已过期 | `401` / `Unauthenticated` | 不可原样重试 | 刷新或获取有效凭据后重试。 |
| `Forbidden` | 已认证主体缺少对应操作权限（如无池管理权限操作 `WarmPool`、非本机管理员调用运维接口） | `403` / `PermissionDenied` | 不可重试 | 权限不足，停止重试。 |
| `NotFound` / `NotVisible` | 目标不存在，或归属其他 `namespace` | `404` / `NotFound` | 不可重试 | 认证后跨 `namespace` 反枚举合并，不暴露跨作用域资源存在性。 |
| `Conflict` | 当前状态不允许该跃迁、`generation` 过期、同幂等键携带不同请求体、隔离区清理仍存在存活进程 | `409` / `FailedPrecondition` | 不可盲重试 | 先查询最新资源状态再决策。 |
| `InFlight` | 相同 `Idempotency-Key` 的在途写请求尚未完成 | `409` / `Aborted`（标记可重试） | **可退避重试** | 保持原 `Idempotency-Key` 退避重试。 |
| `Exhausted` / `Draining` | 宿主机硬容量账本不足（含抢占待命热池后仍不足），或节点处于排空态 | `429` 或 `503` / `ResourceExhausted` | **可退避重试** | 按 `Retry-After` 退避或改派其他节点。 |
| `Incompatible` | 快照与当前节点 VMM/内核/CPU 或客户机协议不兼容 | `422` / `FailedPrecondition` | 不可重试 | 无法在本节点恢复，需冷启动或改派兼容节点。 |
| `OutcomeUnknown` | 越过不可逆物理副作用边界后发生超时/中断/崩溃，或底层物理状态不确定 | `503` / `Unavailable`（标记禁盲重试） | **禁止自动重试** | 必须先读取目标真实状态确认结果后再做补偿。 |
| `Internal` | 未预期内部故障 | `500` / `Internal` | 仅幂等读或按幂等键核实 | 仅返回脱敏错误码与追踪标识。 |
