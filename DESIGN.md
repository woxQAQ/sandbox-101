# Silo Design

Silo 是一个单节点 Agent Sandbox 引擎：在单台 Linux 宿主机上为不可信代码与 AI Agent 提供毫秒级供给、可休眠/快照/分叉、可实时接入工作负载且零明文凭据暴露的微虚机（MicroVM）计算环境。

---

## 1. 系统定位与边界

### 1.1 核心定位
- **单节点微虚机执行与状态引擎**：Silo 运行于单台 Linux 宿主机之上，专注提供单机内的毫秒级沙箱供给、机器状态冻结/恢复/分叉、工作负载实时流式接入、宿主机物理容量硬核算以及零明文凭据暴露的受控出站网络。
- **无账户状态的原语内核**：引擎自身不维护多租户账户体系、商业配额账本或集群调度拓扑，仅作为确定性的单机隔离执行与状态内核，向外部调度平台、边缘网关或直连调用方暴露正交的控制与流式接入原语。

### 1.2 系统外边界
以下能力位于核心引擎之外，通过公开协议与引擎协作：
- **基础设施与多机编排**：VMM 自身实现（直接基于 Cloud Hypervisor，不设跨 Hypervisor 抽象层）、容器编排（CRI/Pod/Service Mesh）、通用镜像构建器（Dockerfile/BuildKit）、多节点集群调度、跨机迁移、跨节点镜像/快照分发、全局 IAM 与商业计费。
- **弹性容量策略（Autoscaler / 调度器）**：流量预测与预热水位决策位于引擎外；外部系统仅向引擎声明期望的待命水位，实例补齐、冻结待命、低优抢占与创建接管由引擎内部闭环。
- **边缘接入网关与协议生态（Preview 反向代理、E2B 兼容层等）**：泛域名路由、HTTP Cookie/CORS 隔离、WebSocket 代理及第三方协议的有状态会话翻译均作为独立非特权网关运行在引擎外，底层消费引擎的控制接口与受限流接入原语。

---

## 2. 领域模型与生命周期

Silo 的持久化领域模型由 **四类核心对象** 构成，辅以区分激活版本的 **`generation`** 与运行态**准入控制**：

| 领域对象 | 核心语义 | 状态演进 | 可见性 |
|---|---|---|---|
| **`Image` & `Snapshot`** | 作为派生源的不可变静态环境与不可变机器状态 | `importing \| capturing -> ready -> deleting`（失去全部非终结态 `Sandbox`、`WarmPool`、未释放 `Instance` 与有效 `Lease` 引用后回收） | 公开资源 |
| **`Sandbox`** | 承载工作负载的逻辑计算环境，持有配置、凭据密文、租约与代数 `generation` | `creating -> running <-> paused -> failed \| destroyed`（重配/重启经未确认过渡态；不可恢复运行故障转入 `failed`，经 `Destroy` 或租约到期转 `destroyed`） | 公开聚合根 |
| **`WarmPool`** | 针对特定源对象与启动规格声明的待命供给池（best-effort `target`） | `active -> deleting` | 公开供给资源 |
| **`Instance`** | 承载单次微虚机执行的宿主机物理载体（私有 COW 卷、专属 `cgroup v2` 与 Linux 内核命名空间隔离环境、VMM 进程收据及算力/磁盘占用） | `starting -> standby \| active -> releasing -> released` | 引擎内部载体（对外隐藏） |

### 模型关系与运行态语义
1. **`Instance` 归属与单向流转（`WarmPool -> Sandbox -> released`）**：
   - 每个 `Instance` 自诞生起即明确归属于某个 `WarmPool`（`standby`）或某个 `Sandbox`，不存在无主实例。
   - 待命 `Instance` 被接管划归 `Sandbox` 的转移**严格单向不可逆**；无论后续激活失败或立即销毁，均直接进入 `releasing`，永不退回 `WarmPool`。
   - 同一 `Sandbox` 任意时刻至多绑定 1 个生效中的 `Instance`；在休眠、重启替换、故障终结或销毁后，尚未完成物理清退（`releasing`）的旧 `Instance` 可短暂并存，并持续占用节点容量账本直至确认释放（`released`）。
2. **激活代数（`generation`）与运行态准入分离**：
   - **`generation`**：`Sandbox` 的持久化单调递增版本号，标识一套生效的运行授权与执行实例上下文。`Create` / `Fork` 初始为 `1`，`Resume` / `Restart` 及变更了安全授权的 `Reconfigure` 递增 `1`；纯租约/`Labels` 更新以及守护进程热重启收养未变更的存活实例时保持 `generation` 不变，既有同代访问授权继续有效。
   - **运行态准入**：`generation` 表达版本，运行态准入表达该版本当前是否开放访问。同一 `running` 态与 `generation` 下，准入在在线快照静默期限制新写流，在重配切换期或守护进程重启尚未完成物理核验与出站重绑前保持关闭。每个 `Sandbox` 至多拥有一个绑定确切 `(instance_id, generation)` 的开放准入上下文，统一追踪活跃工作负载流并在撤销时同步切断连接。
3. **`Image` 与 `Snapshot` 的职责分工**：
   - `Image` 表示从 OCI 产物导入的只读根文件系统（EROFS）、启动包（`kernel/init`）与默认环境元数据（`ENV`/`WORKDIR`/`USER`）。
   - `Snapshot` 是系统内唯一的机器状态快照表示（仅冻结可写层磁盘增量，或包含 `memory + device + disk` 及 VMM/内核/CPU 兼容性指纹）；预构建模板、在线检查点、休眠现场与重启磁盘交接均统一表示为 `Snapshot`，通过内容形态、`Labels` 与 `Lease` 区分保留策略。
4. **操作与模型状态映射**：

| 操作 | `Sandbox` / `WarmPool` | `Image` / `Snapshot` | `Instance` | 访问准入与出站授权 |
|---|---|---|---|---|
| **热池收敛（`WarmPool`）** | 声明/更新期望水位 `target` | 建立只读引用并派生 COW 卷 | 利用空闲容量维持冻结待命 `standby` 实例，超额或被抢占时销毁释放 | 关闭（零外部网络、零凭据、VMM 冻结） |
| **创建（`Create`）** | 新建 `Sandbox`（`gen=1`） | 沿用热池源引用，或建立只读引用并派生 | 将匹配的 `standby` 实例单向划归 `Sandbox`，未命中则新建 | 解冻/卫生重置与出站绑定确认后开放（`gen=1`） |
| **续租 / 元数据（`Renew`）** | 更新租约策略或 `Labels`（`gen` 不变） | 不变 | 原位不变 | 保持开放，不断流 |
| **重配（`Reconfigure`）** | 保留内存与后台进程（授权变更推进 `gen+1`） | 不变（保留 `paused` 内存快照） | 复用当前 `Instance`（不触发重启） | 授权变更时先关闭断流撤权，确认后开放（`gen+1`） |
| **重启（`Restart`）** | 保留身份与磁盘，丢弃内存与进程态（`gen+1`，可换规格） | 经仅磁盘 `Snapshot` 中转派生，完成后解除临时引用 | 停止释放旧 `Instance`，按目标规格新建 `Instance` | 立即关闭断流撤权，新实例就绪后开放（`gen+1`） |
| **在线快照（`Snapshot`）** | 保持 `running`（`gen` 不变） | 封存生成新 `Snapshot` | 短暂暂停捕获后继续运行 | 静默期阻塞新写流，捕获后恢复开放 |
| **休眠（`Pause`）** | 转入 `paused`，持有休眠快照引用 | 封存并绑定新 `Snapshot` | 释放销毁（`releasing -> released`） | 立即关闭断流并吊销出站授权 |
| **恢复（`Resume`）** | 从 `paused` 转回 `running`（`gen+1`） | 从休眠 `Snapshot` 派生，成功后解除休眠引用 | 新建 `Instance` | 卫生重置与出站绑定确认后开放（`gen+1`） |
| **分叉（`Fork`）** | 新建独立子 `Sandbox`（`gen=1`） | 共享源 `Snapshot` 只读引用并派生 | 为子沙箱新建 `Instance` | 卫生重置与出站绑定确认后开放（`gen=1`） |
| **销毁（`Destroy`）** | 转入 `destroyed` 并解除休眠快照引用 | 引用随 `Sandbox` 与 `Instance` 释放而解除 | 推进释放（`releasing -> released`） | 立即关闭断流并吊销出站授权 |

---

## 3. 作用域与授权模型

在不维护账户库与商业配额表的约束下，Silo 通过**逻辑作用域（`namespace`）**与**自包含授权凭据（`Capability`）**在上述领域对象之上建立资源归属与最小权限控制：

### 3.1 逻辑作用域（`namespace`）与归属边界
- **零注册作用域**：`namespace` 是标识资源归属与可见性边界的不透明逻辑隔离域（对应上层平台的租户、项目或工作区）。节点内不设作用域注册表——`namespace` 无需预先创建或销毁，由验签通过的调用凭据即时声明，并在私有资源创建时不可伪造、不可变更地绑定于该资源之上。
- **公共源与私有资源划分**：`Image`、显式公开的 `Snapshot` 及基于二者构建的共享 `WarmPool` 为节点级公共只读/供给资源，允许任意 `namespace` 在 `Create` 时单向派生或接管（派生后的可写状态与实例永不回流共享源）；`Sandbox`、沙箱捕获的私有 `Snapshot`（及 `Lease`）与基于私有快照的 `WarmPool` 均严格绑定单一 `namespace`，恢复、分叉与接管封闭在同一 `namespace` 内。
- **反枚举与幂等分区**：认证通过后的跨 `namespace` 访问统一收敛为 `NotFound`，不暴露跨作用域资源存在性；写操作的 `Idempotency-Key` 按 `namespace` 独立分区去重，不同作用域互不冲突亦无法探测彼此的操作记录。
- **与物理隔离正交**：`namespace` 仅界定控制归属与访问授权，不代表共享内网或共享宿主机执行载体；同一 `namespace` 下的不同 `Sandbox` 底层依然运行于各自完全独立的 `Instance`（独立微虚机、Linux 内核命名空间与默认全拒绝网络边界）中。
- **检索元数据解耦（`Labels`）**：资源附带的用户可读写 `Labels` 仅承载检索过滤与外部编排元数据，不参与归属判定、权限校验或生命周期控制。

### 3.2 授权主体（`Capability` 与节点管理员）
- **离线验签 `Capability`（远程接入）**：协议边界仅凭节点信任密钥离线核验签名与有效期，零账户存储查询。每张 `Capability` 声明所属 `namespace` 与允许的操作权限集，并支持按最小权限原则收窄至**单一 `sandbox_id`、指定端口、精确 `generation` 以及是否允许触发按需唤醒或自动续租**（供外置网关或下游不可信端安全代持；代数推进或沙箱终结后绑定旧代的受限凭据自动失效）。
- **本机节点管理员（UDS `SO_PEERCRED`）**：宿主机本机通过受限 Unix Domain Socket 接入并经内核对端身份核验的主体映射为节点管理员，拥有 `Image` 导入、`WarmPool` 水位配置（亦可由具备专用池管理权限的 `Capability` 执行）、节点排空（`Draining`）与全局健康观测权限。

---

## 4. 系统不变量

1. **隔离先于可达，撤权先于切换**：
   - 实例在完成客户机卫生初始化（含快照恢复或热池解冻后的墙上时钟校准、内核 RNG 熵池重播、主机名与网络身份重置）、宿主机网络隔离就绪及出站凭据绑定确认前，不开放工作负载准入，亦不产生外部网络通信。
   - 任何推进 `generation` 或离开 `running` 态的跃迁，均在变更物理状态或策略前先关闭准入、切断活跃工作负载连接并吊销出站绑定。无法证实隔离有效的实例一律拒绝服务（Fail-Closed）。
2. **物理容量硬核算与业务优先**：
   - 节点算力（vCPU、内存）与磁盘安全水位由全部未达 `released` 终态的 `Instance`（`starting`、`standby`、`active`、`releasing`）及全部在途或就绪的 `Image`/`Snapshot` 共同占用；仅在物理资源确认回收后才归还账本额度。
   - `WarmPool.target` 仅消费空闲剩余容量；真实业务供给在额度不足时优先抢占未交付的 `standby` 实例，且资源承压或存在在途业务供给时抑制热池补充。
3. **内核归属权威与未证实清退保留**：
   - 每个 `Instance` 均运行于独占且永不复用的专属内核 `cgroup v2` 叶节点中；实例热收养须同时核验该专属 cgroup 归属、持久化进程收据与 VMM 控制通道健康（不采信裸 PID 或不可信客户机自报状态），任一核验不满足均拒绝收养并转入 `releasing`。
   - 实例清退直接以专属 `cgroup v2` 作用域为内核级终止边界；仅在确认专属 cgroup 内零存活进程且网络、挂载与 COW 卷均已移除（或宿主机 `boot_id` 更替证实旧内核态已消亡）后，`Instance` 才转入 `released`。若遭遇内核不可中断阻塞或观测异常，系统不将其折算为“已退出”，而是保持 `releasing` 持续占用容量账本、禁止封存或复用其可写卷，并由后台退避重试收敛。
4. **状态源不可变与引用完整性**：
   - 处于 `ready` 态的 `Image` 与 `Snapshot` 物理只读不可变；所有 `Instance` 仅在各自单向派生的 COW 可写卷上运行，写入绝不回染共享源。
   - 凡被非终结态 `Sandbox`（`creating` / `running` / `paused`）、`WarmPool`、未释放 `Instance` 或有效 `Lease` 引用的存储对象均受引用保护，不可转入 `deleting` 或被回收。
5. **崩溃一致性与明确副作用边界**：
   - 跨宿主机物理副作用的状态跃迁均先持久化过渡态与资源预留，待外部物理操作确认后再提交终态。
   - 未跨越首个不可逆物理副作用前的失败可干净回退并释放幂等键；越过副作用边界后发生的超时、中断或进程崩溃一律将幂等记录封存为结果未知（`OutcomeUnknown`），禁止自动重放，由收敛流程依据宿主机物理事实推进至确定态。
6. **凭据零明文跨境与同步审计**：
   - 外部凭据以非特权 `silo-egress` 进程的公钥做信封加密（`SealedBlob`）：控制面仅持久化密文块，微虚机内仅注入无敏感语义的占位符与公开 CA 证书，明文仅存在于 `silo-egress` 内存中且仅对精确匹配的授权主机名注入（不支持通配符域名注入）。
   - 出站放行与凭据注入均以脱敏审计记录同步落盘为前置条件，审计写入失败立即拒绝请求。

---

## 5. 核心操作语义

### 5.1 声明式预热池与创建（`WarmPool` / `Create`）
- **预热池（`WarmPool`）**：按第 3 节的作用域与池管理权限划分全局共享池与 `namespace` 私有池。待命实例采用**冻结待命**语义——`Image` 源在全拒绝网络与零凭据下启动至 `guest/agent` 就绪握手后立即冻结 VMM vCPU，`Snapshot` 源加载机器状态后直接保持 VMM 冻结进入 `standby`，待命期零 CPU 消耗且内部状态不随时间漂移。
- **创建（`Create`）**：支持从 `Image` 或 `Snapshot` 创建。若存在作用域可见、源对象与启动规格及兼容性指纹均匹配的 `standby` 实例，则原子将其归属单向划归新 `Sandbox(gen=1)`，解冻后执行完整卫生重置并绑定策略与 `SealedBlob`；未命中时新建 `Instance`（剩余容量不足则立即无等待强杀回收低优 `standby` 实例腾出额度）。激活就绪后提交 `running` 并开放准入。

### 5.2 续租、热重配与显式重启（`Renew` / `Reconfigure` / `Restart`）
配置的生效范围与沙箱四层状态（身份 / 持久化磁盘 / 内存与后台进程 / 活跃连接）的保留承诺严格对应：
- **续租与元数据（`Renew`）**：更新租约策略（`TTL` / `on_expire` / `auto_renew` / `wake_on_access`）或 `Labels`，保持身份、磁盘、内存进程与活跃连接全部不变，不推进 `generation`。
- **在线热重配（`Reconfigure`）**：更新出站策略、`SealedBlob` 凭据或后续新建进程的默认执行参数（`ENV`/`WORKDIR`/`USER`）。保留机器内存执行态与独立后台（detached）进程，不替换 `Instance`，也不丢弃 `paused` 沙箱的内存快照；若请求包含 vCPU/内存等启动规格变更则无副作用前置拒绝。涉及安全授权变更时推进 `generation`，先关闭准入切断现有连接（绑定在连接上的前台流式调用随之结束）并吊销旧出站绑定，经未确认过渡态完成新授权激活后再开放新代准入。
- **显式重启（`Restart`）**：保留 `Sandbox` 身份与可写磁盘数据，显式丢弃内存与全部进程状态，替换 `Instance`（支持原规格重启或应用新启动规格）并推进 `generation`。升配时先预留净增容量差额（不足则无损拒绝）；对 `running` 沙箱，关闭准入与出站授权后限时尝试客户机静默（客户机卡死无响应不阻塞停止流程），**仅在确认旧 `Instance` 完全退出后**将其可写卷封存为仅磁盘 `Snapshot` 交由 `Sandbox` 持有，再派生启动新 `Instance`（对 `paused` 沙箱则忽略原休眠快照的内存部分，仅从其磁盘层派生新 `Instance`）。若旧 `Instance` 未能在时限内确认彻底退出（专属 cgroup 仍残留进程），禁止封存或复用其磁盘以防双写损坏，将该旧 `Instance` 转入 `releasing` 后台继续清退并将 `Sandbox` 置为 `failed`；若封盘完成后新实例启动失败，磁盘快照继续留在 `Sandbox` 名下（降级为仅磁盘 `paused` 态），保证磁盘数据不丢失。

### 5.3 快照、休眠、恢复与分叉（`Snapshot` / `Pause` / `Resume` / `Fork`）
- **在线快照（`Snapshot`）与休眠（`Pause`）**：`Snapshot` 在准入层阻塞新写流（`Pause` 直接关闭准入断流并吊销出站授权），驱动客户机 `quiesce` 刷盘静默后暂停 VMM 捕获机器状态与磁盘增量，经完整性与兼容性指纹校验后原子封存为 `ready` `Snapshot`。`Snapshot` 随后恢复实例运行；`Pause` 则将 `Sandbox` 置为持有该快照引用的 `paused` 态，并释放原 `Instance` 回收算力。
- **恢复（`Resume`）与分叉（`Fork`）**：校验源 `Snapshot` 就绪与硬件/VMM 兼容性后分配新 `Instance`（`Resume` 将既有 `paused` 沙箱推进至 `generation+1` 并在成功后解除休眠快照持有，`Fork` 创建独立子 `Sandbox` 且 `gen=1`），COW 派生磁盘与内存映射恢复运行，完成客户机时钟/RNG/身份卫生重置与出站绑定后开放准入。

### 5.4 异常终结与显式销毁（`failed` / `Destroy`）
- **不可恢复故障终结（`failed`）**：当 `running` 沙箱的底层 VMM 进程意外退出（客户机崩溃、VMM 异常或 cgroup OOM），或重配/重启因物理状态不可恢复而中止时，系统立即关闭准入切断连接、吊销出站授权，记录脱敏故障原因并将 `Sandbox` 置为 `failed`，关联 `Instance` 转入 `releasing` 自动推进物理清退与容量归还。
- **显式销毁（`Destroy`）**：对任意非 `destroyed` 态（含 `failed`）幂等终结 `Sandbox`——关闭准入切断活跃连接并吊销出站授权，解除休眠快照引用，立即将 `Sandbox` 置为 `destroyed`，并将关联 `Instance` 转入 `releasing` 直至物理资源确认清退为 `released`。

### 5.5 工作负载接入（`OpenStream` / `OpenPort`）
- 系统提供面向结构化操作（`exec`/`fs`）的多路复用流 `OpenStream` 与面向沙箱内部端口的原始字节流 `OpenPort`：
  - **运行态准入**：针对 `running` 沙箱直接核验内存准入开放态、调用方 `namespace`/Capability、有效租约与匹配 `generation`，将连接纳入该代活跃连接组；底层 VMM 意外退出或代数切换时即时触发关闭断流。启用 `auto_renew` 且携带续租权限的访问按节流窗口推进租约到期时间。
  - **按需唤醒（`wake_on_access`）**：访问未过期的 `paused` 沙箱且沙箱策略与调用方 `Capability` 均允许唤醒时，系统按沙箱合并并发唤醒请求，执行一次完整 `Resume` 后放行建流。

### 5.6 崩溃恢复与资源回收
- **启动收敛（先于对外服务监听，初始准入全关闭）**：清理未完成导入或捕获的暂存产物；将越过副作用边界的未决幂等记录标记为 `OutcomeUnknown`；依据专属 cgroup 与物理收据全量核对未释放 `Instance`——归属已确认 `running` `Sandbox` 且 cgroup、收据及控制通道均存活一致的实例在保持原 `generation` 不变的前提下重绑 `silo-egress` 并恢复开放准入（透明热收养）；归属 `running` `Sandbox` 但底层实例已退出或核验失配，以及 `Sandbox` 中断于未确认过渡态（`creating` / 重配 / 重启）的，拒绝收养并将 `Sandbox` 置为 `failed`，其关联 `Instance` 连同残留 `standby`、`releasing` 实例一并按专属 cgroup 推进物理清退（`releasing -> released`）。
- **周期收敛与垃圾回收**：运行期按到期策略（`pause` 或 `destroy`，处于 `failed` 态的到期沙箱统一归入 `destroyed`）处理到期租约；退避重试滞留 `releasing` 实例的物理清退（长期滞留实例纳入节点健康诊断告警）；在空闲容量充裕且无业务竞争时维持 `WarmPool` 水位；自动回收无非终结态 `Sandbox`、无 `WarmPool`、无未释放 `Instance` 且无有效 `Lease` 引用的 `Image`、`Snapshot` 与孤立存储层。

---

## 6. 系统拓扑、信任域与组件边界

### 6.1 进程与信任域
1. **主控守护进程（`silo`）**：独占节点状态存储与数据目录元数据，承载协议接入、核心领域状态协调与宿主机隔离调度。
2. **低权限镜像物化进程（Unpack Worker）**：在降权隔离上下文中解包外部 OCI 归档并构建只读 EROFS 文件系统，将不可信归档解析与主控特权域隔离。
3. **非特权出站与凭据进程（`silo-egress`）**：独立低权限 OS 进程，独占信封解密私钥与 MITM CA 私钥，无宿主机内核管理特权、无控制面状态库访问权，仅通过受控本地 IPC 接收绑定与吊销指令。
4. **不可信客户机域（MicroVM `guest`）**：运行 `guest/init`（PID 1）与 `guest/agent`，经端口物理隔离的 vsock `Control` 通道与 `Workload` 通道同宿主机通信；客户机侧一切输出均视为不可信输入。

### 6.2 组件职责划分

| 组件 | 性质 | 核心职责 | 边界约束 |
|---|---|---|---|
| **`core`** | 核心状态域 | `Image`、`Snapshot`（含 `Lease`）、`WarmPool`、`Sandbox` 与 `Instance` 全生命周期状态演进与 `generation` 推进、节点硬容量账本、基于持久引用图的垃圾回收决策、运行态准入控制与连接驱逐、幂等记录、启动与周期收敛。 | 独占控制面状态库 `store` 读写权；不对外暴露 `Instance`，不存储明文凭据，不承载 L7 代理转发。 |
| **`storage`** | 宿主机存储机制 | 调用低权限物化进程执行 OCI 解包与只读 EROFS 构建、按 `diff_id` 内容寻址层文件管理、快照载荷落盘封存与完整性校验、面向 `Instance` 的 reflink COW 可写卷派生与物理目录清理。 | 无持久化状态（不访问状态库 `store`），不参与引用计数或容量账本决策，不跨节点分发。 |
| **`runtime`** | 宿主机虚拟化机制 | 基于冻结的 `Instance` 描述符驱动 Cloud Hypervisor 进程托管（含 vCPU 冻结/解冻与快照捕获/映射恢复）、jail/seccomp/降权 UID、专属 `cgroup v2` 隔离与资源限额、挂载与默认全拒绝网络命名空间隔离、基于专属 cgroup / 收据 / `pidfd` 的存活观测与退出通知、以专属 cgroup 为边界的进程强杀与宿主机现场清退校验。 | 无持久化状态，单一绑定 Cloud Hypervisor（不设多 VMM 插件抽象），无业务重试决策，不接触凭据真值，不凭裸 PID 操作宿主机进程。 |
| **`egress`** | 独立出站与凭据域（`silo-egress`） | 信封私钥与 MITM CA 私钥保管、每沙箱隔离出站代理端点、域名白名单与 DNS 解析后 IP 守卫（阻断私网/环回/云元数据地址及 DNS Rebinding）、精确主机名凭据注入、同步落盘审计。 | 不持有宿主机特权，不访问控制面状态库，不支持通配符凭据注入或降级放通。 |
| **`guest`** | 客户机内执行机制 | `init` 挂载只读下层 + COW 上层根文件系统、收割僵尸进程并守护 `agent`；`agent` 分离承载 `Control`（激活、卫生重置、静默刷盘）与 `Workload`（进程/PTY、文件、端口流转发）。 | 无宿主机状态或配额权威，不接触真实外部凭据，`Workload` 流量不可触达 `Control` 通道。 |
| **`api`** | 协议接入边界 | 承载原生控制与多路复用流协议（TCP `Capability` 接入与本机 UDS `SO_PEERCRED` 运维接入）、身份认证与 `Principal(namespace, capabilities)` 提取、请求校验、错误语义映射与出口统一脱敏。 | 无业务持久化状态，不承载热池策略、HTTP Preview 反代或第三方有状态兼容会话。 |

### 6.3 组件依赖方向
- **调用拓扑**：
  - `外部调用方 / 外置网关 / 外置弹性控制器` → `api` → `core`
  - `core` → `store` / `storage` / `runtime` / `egress` / `guest`
  - `storage` → 低权限物化进程 / 本地 COW 文件系统
  - `guest` ↔ `egress`（受控隔离出站端点）
- **隔离约束**：`core` 是主控进程内唯一读写控制面状态库 `store` 的组件；内部组件不反向依赖 `api`；`storage`、`runtime`、`egress`、`guest` 均无状态库访问权，且 `storage`、`runtime`、`egress` 彼此互不直连。

---

## 7. 错误模型、脱敏与恢复契约

### 7.1 错误层次与边界脱敏
- **引擎故障与客户机工作负载结果分离**：客户机内进程非零退出码属于正常执行结果而非引擎错误；准入通过后的客户机内部状态（如沙箱内目标端口未监听、客户机内目标路径不存在）作为工作负载流内状态传递，不混同于沙箱资源 `NotFound` 或宿主机节点 `Unavailable`。
- **出口统一脱敏**：对外错误响应与出站审计日志统一剥离真实凭据值、认证头（`Authorization`/`Cookie`）、完整上游 URL/Query、宿主机私有路径、内部存储语句与堆栈信息。
- **结构化诊断标识**：内部故障现场由 `(op, namespace, sandbox_id, instance_id, generation, cause)` 唯一归因。

### 7.2 副作用与恢复三态
所有跨越 `api` 边界的引擎错误均携带稳定的**错误类别码**与显式的**三态恢复属性**（不依赖有损的传输层状态码单独推断重试安全性）：
1. **`Retryable`（零副作用 · 可自动重试）**：失败发生在任何不可逆物理副作用之前，调用方或调度器可携原请求（及原 `Idempotency-Key`）按退避指示自动重试或改派其他节点。
2. **`NonRetryable`（零副作用 · 确定性拒绝）**：失败发生在不可逆物理副作用之前，但原样重发必然再次失败；调用方须修正参数、更新凭据、切换兼容节点或读取最新资源状态后再做业务决策。
3. **`OutcomeUnknown`（副作用未知 · 禁止盲目重试）**：失败或中断发生在跨越不可逆物理副作用边界之后（或底层物理状态无法确认），目标状态可能已生效也可能未生效；严禁自动生成新请求重放，必须先查询目标真实状态或凭同一 `Idempotency-Key` 核实结果后再做补偿。

### 7.3 规范错误类别

| 错误类别 | 语义与触发条件 | 恢复属性 | 调用方恢复约定 |
|---|---|---|---|
| `InvalidInput` | 参数非法、规格越界、策略/密文格式错误，或请求包含当前操作不允许的字段（如向 `Reconfigure` 提交启动规格变更） | `NonRetryable` | 修正请求内容后再发起。 |
| `Unauthenticated` | 缺失认证凭据、签名无效或 `Capability` 已过期 | `NonRetryable` | 刷新或获取有效 `Capability` 后发起。 |
| `Forbidden` | 已认证主体缺少对应操作授权（如无池管理权限变更 `WarmPool`、凭禁止唤醒的受限 `Capability` 触发唤醒、非节点管理员访问运维接口） | `NonRetryable` | 权限不足，停止重试。 |
| `NotFound` | 目标资源不存在，或归属其他 `namespace`（认证后跨作用域访问统一反枚举为此类） | `NonRetryable` | 目标不可达，不暴露跨 `namespace` 资源存在性。 |
| `Conflict` | 资源当前状态不允许该跃迁（如对 `failed` 或 `destroyed` 沙箱发起运行态操作）、`generation` 过期，或同一 `Idempotency-Key` 绑定了不同请求体 | `NonRetryable` | 先读取资源最新状态再决策（幂等键冲突需更换新键）。 |
| `Incompatible` | 镜像架构或快照的 VMM/内核/CPU/客户机协议指纹与当前节点不兼容 | `NonRetryable` | 无法在本节点恢复，改为从 `Image` 冷建或路由至兼容节点。 |
| `InFlight` | 相同 `Idempotency-Key` 与相同请求体的写操作仍在执行中 | `Retryable` | 保持原 `Idempotency-Key` 按退避指示重试以获取同一操作结果。 |
| `Exhausted` | 节点硬容量账本（算力或磁盘安全水位）在抢占待命热池后仍不足以满足请求 | `Retryable` | 节点本身健康，可退避重试、缩减请求规格或改派其他节点。 |
| `Unavailable` | 节点处于排空态（`Draining`），或未跨越副作用边界前的瞬时故障（如远端镜像拉取网络抖动、准入排队超时） | `Retryable` | 确认无副作用，可按退避指示重试或将新流量切往其他节点。 |
| `OutcomeUnknown` | 越过不可逆物理副作用边界后发生超时、连接中断、进程崩溃，或宿主机物理状态观测不确定 | `OutcomeUnknown` | 禁止自动重放；先通过查询接口确认资源真实状态后再补偿。 |
| `Internal` | 未跨越不可逆物理副作用的未预期内部故障 | `NonRetryable` | 仅返回脱敏错误码与追踪标识，不作自动盲重试。 |
