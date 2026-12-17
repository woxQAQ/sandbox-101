# Silo Design

Silo 是一个单节点 Agent Sandbox 引擎：在单台 Linux 宿主机上为不可信代码与 AI Agent 提供毫秒级供给、可休眠/快照/分叉、可实时接入工作负载且零明文凭据暴露的微虚机（MicroVM）计算环境。

---

## 1. 系统定位与边界

### 1.1 核心定位
- **单节点微虚机执行与状态引擎**：Silo 运行于单台 Linux 宿主机之上，专注提供单机内的毫秒级沙箱供给、机器状态冻结/恢复/分叉、工作负载实时流式接入、宿主机物理容量硬核算，以及纯 `virtio-vsock` 驱动、零虚拟网卡（无 L3 直连）且零明文凭据暴露的受控出站网络。
- **无账户状态的原语内核**：引擎自身不维护多租户账户体系、商业配额账本或集群调度拓扑，仅作为确定性的单机隔离执行与状态内核，向外部调度平台、边缘网关或直连调用方暴露正交的控制与流式接入原语。

### 1.2 系统外边界
以下能力位于核心引擎之外，通过公开协议与引擎协作：
- **基础设施与多机编排**：VMM 自身实现（直接基于 Cloud Hypervisor，不设跨 Hypervisor 抽象层）、容器编排（CRI/Pod/Service Mesh）、通用镜像构建器（Dockerfile/BuildKit）、多节点集群调度、跨机迁移、跨节点镜像/快照分发、全局 IAM 与商业计费。
- **集群路由与节点扩缩容（Scheduler / Autoscaler）**：跨节点亲和路由（如按源镜像/快照局部性汇聚流量）与宿主机扩缩容位于引擎外（多机部署时由驻留本机的外部节点代理经本机 UDS 运维接口执行镜像导入、节点排空与容量采集）。引擎对外仅上报节点健康与可调度可用容量（原始空闲容量 + 可即时抢占的待命缓存容量），不暴露预热池对象或水位控制协议，单机内的投机待命缓存（`Standby Cache`）、命中接管与容量抢占由引擎内部透明闭环。
- **边缘接入网关与协议生态（Preview 反向代理、E2B 兼容层等）**：泛域名路由、HTTP Cookie/CORS 隔离、WebSocket 代理及第三方协议的有状态会话翻译均作为独立非特权网关运行在引擎外，底层消费引擎的控制接口与受限流接入原语。

---

## 2. 领域模型与生命周期

Silo 对外暴露 **`Image`、`Snapshot`、`Sandbox` 三类公开领域对象**，对内以隐藏的 **`Instance`** 作为宿主机物理执行载体，并辅以标识安全授权纪元的 **`generation`** 与运行态**准入栅栏（`Admission Gate`）**：

| 领域对象 | 核心语义 | 状态演进 | 可见性 |
|---|---|---|---|
| **`Image`** | 从 OCI 产物导入的不可变静态根文件系统（EROFS）、启动包（`kernel/init`）与默认环境元数据 | `importing -> ready -> deleting`（经节点管理员显式 `Delete` 且无非终结态 `Sandbox` 与未删除 `Snapshot` 引用后转入 `deleting`，关联 `Instance` 全部 `released` 后物理回收） | 节点公共资源 |
| **`Snapshot`** | 封存的不可变全量机器状态（`memory + device + 可写磁盘层增量` 及宿主机兼容性指纹） | `capturing -> ready -> deleting`（经显式 `Delete` 或可选内联 `TTL` 到期且无活跃/在途 `Sandbox` 引用后转入 `deleting`，关联 `Instance` 全部 `released` 后物理回收） | `namespace` 私有资源 |
| **`Sandbox`** | 承载工作负载的逻辑计算环境，持有运行配置、凭据密文（`SealedBlob`）、生命周期策略与授权代数 `generation` | `creating -> running <-> paused -> failed \| destroyed`（跨物理副作用的操作以持久化在途标记 `pending_op` 衔接；不可恢复故障转入 `failed`，经 `Destroy` 或到期策略转 `destroyed`） | `namespace` 私有聚合根 |
| **`Instance`** | 承载单次微虚机执行的宿主机物理载体（私有 COW 可写卷、专属 `cgroup v2` 叶节点、离线空网络命名空间、VMM 进程收据及算力/磁盘占用） | `starting -> standby \| active -> releasing -> released` | 引擎内部载体（对外隐藏） |

### 模型关系与运行态语义
1. **`Instance` 归属与单向流转（`Standby Cache -> Sandbox -> released`）**：
   - 每个 `Instance` 自诞生起即明确归属于引擎内部**待命缓存（`Standby Cache`）**（仅绑定不可变的 `(source, shape, 兼容性指纹)`，无 `namespace`、无凭据、无外部网络通路且 VMM vCPU 冻结，处于 `starting | standby`）或归属于某个 **`Sandbox`**，不存在无主实例。
   - 待命 `Instance(standby)` 被接管划归 `Sandbox` 的转移**严格单向不可逆**；一旦绑定 `Sandbox`，无论后续激活失败或立即销毁，均直接转入 `releasing`，永不退回 `Standby Cache`。
   - 同一 `Sandbox` 任意时刻至多绑定 1 个生效中的 `Instance`；在休眠、重启替换、故障终结或销毁后，尚未完成物理清退（`releasing`）的旧 `Instance` 可短暂并存，并持续占用节点容量账本直至确认释放（`released`）。
2. **授权代数（`generation`）、物理载体标识（`instance_id`）与准入栅栏（`Admission Gate`）分离**：
   - **`generation`**：`Sandbox` 的持久化单调递增授权纪元号，标识一套生效的安全授权与进程连续性契约。`Create` / `Fork` 初始为 `1`；仅在变更了出站策略或凭据的 `Reconfigure` 以及显式丢弃内存进程态的 `Restart` 时递增 `1`；**`Renew`、`Update`、`Capture`、透明休眠与恢复（`Pause <-> Resume`）以及守护进程热重启收养均保持 `generation` 不变**，使绑定该代的受限 `Capability`（含允许按需唤醒的凭据）跨休眠周期持续有效。
   - **准入栅栏（`Admission Gate`）**：`core` 为每个 `Sandbox` 在内存中维护的实时连接准入控制器，状态为 `closed | quiescing | open(instance_id, generation)`。`generation` 核验对外授权纪元，`instance_id` 隔离前后不同物理微虚机化身。在线快照捕获（`Capture`）窗口短暂置为 `quiescing` 挂起新建流准入；休眠、重配切换、重启或守护进程启动尚未完成物理核验与出站重绑前保持 `closed`。每个 `Sandbox` 至多拥有一个绑定确切 `(instance_id, generation)` 的 `open` 栅栏，统一登记活跃工作负载连接句柄并在关闭时同步触发断流。
3. **`Image` 与 `Snapshot` 的职责分工**：
   - `Image` 表示节点管理员导入的节点级公共只读根文件系统（EROFS）、启动包（`kernel/init`）与默认环境元数据（`ENV`/`WORKDIR`/`USER`）；公共镜像的毫秒级供给由内部 `Standby Cache` 预启动至 `guest/agent` 就绪握手后冻结 vCPU 透明加速。
   - `Snapshot` 是 `namespace` 私有的统一全量机器状态快照（`memory + device + 可写磁盘层增量` 及 VMM/内核/CPU/客户机协议兼容性指纹），不设仅磁盘变体或跨 `namespace` 公开快照。用户显式捕获（`Capture`）生成的 `Snapshot` 可带可选内联保留期（`expires_at`）；沙箱休眠（`Pause`）生成的内部休眠快照采用同一物理封存格式，专属绑定于该 `Sandbox` 并随 `Resume`、`Restart` 或 `Destroy` 自动释放。
4. **操作与模型状态映射**：

| 操作 | `Sandbox` | `Image` / `Snapshot` | `Instance` | `Admission Gate` 与出站授权 |
|---|---|---|---|---|
| **创建（`Create`）** | 新建 `Sandbox`（`gen=1`） | 建立对公共 `Image` 或同 `namespace` `Snapshot` 的只读引用 | 单向接管匹配的 `standby` 实例，未命中则新建 | 解冻/卫生重置与出站绑定确认后 `open(inst, gen=1)` |
| **分叉（`Fork`）** | 从同 `namespace` 的 `running \| paused` 父沙箱新建子 `Sandbox`（`gen=1`） | 不生成持久化 `Snapshot`（共享父底层只读源引用） | 父沙箱原态无损；按父当前规格 COW 派生新建子 `Instance` | 子实例完整卫生重置与出站绑定确认后 `open(child_inst, gen=1)` |
| **续期（`Renew`）** | 仅延长有效租期到期时间（`gen` 不变） | 不变 | 原位不变 | 保持 `open`，不断流 |
| **更新策略（`Update`）** | 更新 `Labels` 或生命周期策略（`gen` 不变） | 不变 | 原位不变 | 保持 `open`，不断流 |
| **重配（`Reconfigure`）** | 保留内存与后台进程（安全授权变更推进 `gen+1`） | 不变（`paused` 保留内部休眠快照） | 复用当前 `Instance`（不触发重启） | 安全变更时先 `closed` 断流撤权，确认后 `open(inst, gen+1)` |
| **重启（`Restart`）** | 保留身份与可写磁盘，丢弃内存与进程态（`gen+1`，可换规格） | `paused` 沙箱仅提取休眠快照磁盘层后解除休眠持有 | 停止释放旧 `Instance`，保留/派生私有 COW 可写卷冷启新 `Instance` | 立即 `closed` 断流撤权，新实例就绪后 `open(new_inst, gen+1)` |
| **捕获快照（`Capture`）** | 保持 `running`（`gen` 不变） | 封存生成同 `namespace` 新 `Snapshot` | 短暂暂停捕获后继续运行 | `quiescing` 短暂挂起新流准入，捕获后恢复 `open` |
| **休眠（`Pause`）** | 转入 `paused`（`gen` 不变），持有内部休眠快照 | 封存并绑定内部休眠 `Snapshot` | 释放销毁（`releasing -> released`） | 立即 `closed` 断流并吊销出站授权 |
| **恢复（`Resume`）** | 从 `paused` 转回 `running`（`gen` 不变） | 从内部休眠 `Snapshot` 派生，成功后解除持有 | 新建 `Instance`（分配新 `instance_id`） | 卫生重置与出站绑定确认后 `open(new_inst, gen)` |
| **销毁（`Destroy`）** | 转入 `destroyed` 并解除内部休眠快照持有 | 引用随 `Sandbox` 与 `Instance` 释放而解除 | 推进释放（`releasing -> released`） | 立即 `closed` 断流并吊销出站授权 |

---

## 3. 作用域与授权模型

在不维护账户库与商业配额表的约束下，Silo 通过**逻辑作用域（`namespace`）**与**自包含授权凭据（`Capability`）**在上述领域对象之上建立资源归属与最小权限控制：

### 3.1 逻辑作用域（`namespace`）与归属边界
- **零注册作用域**：`namespace` 是标识资源归属与可见性边界的不透明逻辑隔离域（对应上层平台的租户、项目或工作区）。节点内不设作用域注册表——`namespace` 无需预先创建或销毁，由验签通过的调用凭据即时声明，并在私有资源创建时不可伪造、不可变更地绑定于该资源之上。
- **公共源与私有资源静态划分**：`Image` 恒为节点级公共只读源（由本机节点管理员维护），允许任意 `namespace` 单向派生（派生后的可写状态与实例永不回流共享源）；`Snapshot` 与 `Sandbox` 恒为单一 `namespace` 私有资源，查询、捕获、恢复、分叉与删除严格封闭在同一 `namespace` 内。内部 `Standby Cache` 中的 `Instance(standby)` 尚未接触任何租户配置、出站通路或凭据，仅作为不可变 `(source, shape, 兼容性指纹)` 的无作用域物理缓存存在；调用方仅在通过源对象可见性校验后方可单向接管对应待命实例。
- **反枚举与幂等分区**：认证通过后的跨 `namespace` 访问统一收敛为 `NotFound`，不暴露跨作用域资源存在性；写操作的 `Idempotency-Key` 按 `namespace` 独立分区去重，不同作用域互不冲突亦无法探测彼此的操作记录。
- **与物理隔离正交**：`namespace` 仅界定控制归属与访问授权，不代表共享内网或共享宿主机执行载体；同一 `namespace` 下的不同 `Sandbox` 底层依然运行于各自完全独立的 `Instance`（独立微虚机、专属 `cgroup v2` 与无虚拟网卡的离线空网络命名空间）中。
- **检索元数据解耦（`Labels`）**：资源附带的用户可读写 `Labels` 仅承载检索过滤与外部编排元数据，不参与归属判定、权限校验或生命周期控制。

### 3.2 授权主体（`Capability` 与节点管理员）
- **离线验签 `Capability`（远程接入）**：协议边界仅凭节点信任密钥离线核验签名与有效期，零账户存储查询。每张 `Capability` 声明所属 `namespace` 与细粒度操作权限集（如将纯续期 `Renew` 与策略变更 `Update` 分离），并支持按最小权限原则收窄至**单一 `sandbox_id`、指定端口、精确 `generation` 以及是否允许触发按需唤醒（`wake_on_access`）或自动续期（`auto_renew`）**（供外置网关或下游不可信端安全代持；透明 `Pause <-> Resume` 保持同代有效，`Restart`、安全 `Reconfigure` 或沙箱终结后旧代凭据立即失效）。
- **本机节点管理员（UDS `SO_PEERCRED`）**：宿主机本机通过受限 Unix Domain Socket 接入并经内核对端身份核验的主体映射为节点管理员，拥有 `Image` 导入与删除、节点排空（`Draining`）及全局健康与可调度容量观测权限。

---

## 4. 系统不变量

1. **隔离先于可达，撤权先于切换**：
   - 实例在完成客户机卫生初始化（含快照恢复、分叉或待命实例解冻后的墙上时钟校准、内核 CRNG 熵池重播、主机名重置，以及**复位继承自父内存的存量 `guest/agent` 工作负载连接与半开出站套接字**）、宿主机离线空 `netns` 隔离就绪及 `silo-egress` 出站绑定确认前，不开放 `Admission Gate`，亦不产生外部网络通信。
   - 任何推进 `generation` 或离开 `running` 态的跃迁，均在变更物理状态或策略前先将 `Admission Gate` 置为 `closed`、切断活跃工作负载连接并吊销 `silo-egress` 出站绑定。无法证实隔离有效的实例一律拒绝服务（Fail-Closed）。
2. **物理容量硬核算与业务优先**：
   - 节点算力（vCPU、内存）与磁盘安全水位由全部未达 `released` 终态的 `Instance`（`starting`、`standby`、`active`、`releasing`）及全部未完成物理删除的 `Image`/`Snapshot` 共同占用；仅在物理资源确认回收后才归还硬账本额度。
   - 内部 `Standby Cache` 仅消费空闲剩余容量，且在节点 `Draining`、资源承压或存在在途前台供给竞争时自动抑制补充；真实业务供给在原始空闲额度不足时，按单实例短超时对缓存内 `starting | standby` 实例执行零等待 `cgroup.kill` 与卷拆卸（若个别实例卡在 `releasing` 超时则保留其账本占用交后台收敛，并立即跳选下一待命实例），**确认推进至 `released` 归还硬账本后**再划拨额度（严防物理内存瞬时超卖）。节点对外上报的可调度可用容量为**原始空闲容量与可抢占待命缓存容量之和**。
3. **内核归属权威与未证实清退保留**：
   - 每个 `Instance` 均运行于独占且永不复用的专属内核 `cgroup v2` 叶节点中；实例热收养须同时核验该专属 cgroup 归属、持久化进程收据与 VMM 控制通道健康（不采信裸 PID 或不可信客户机自报状态），任一核验不满足均拒绝收养并转入 `releasing`。
   - 实例清退直接以专属 `cgroup v2` 作用域为内核级终止边界；仅在确认专属 cgroup 内零存活进程且挂载、套接字与 COW 卷均已移除（或宿主机 `boot_id` 更替证实旧内核态已消亡）后，`Instance` 才转入 `released`。若遭遇内核不可中断阻塞或观测异常，系统不将其折算为“已退出”，而是保持 `releasing` 持续占用容量账本、禁止封存或复用其可写卷，并由后台退避重试收敛。
4. **状态源不可变与事务级引用完整性**：
   - 处于 `ready` 态的 `Image` 与 `Snapshot` 物理只读不可变；所有 `Instance` 仅在各自单向派生的 COW 可写卷上运行，写入绝不回染共享源。
   - 凡被非终结态 `Sandbox`（`creating` / `running` / `paused`）或未删除 `Snapshot` 引用的 `Image`、以及被非终结态 `Sandbox`（作为派生源或内部休眠状态）引用的 `Snapshot` 均在 `core` 单库事务内受引用保护，创建派生与源删除严格互斥。`Standby Cache` 不阻塞源对象逻辑删除——源对象一旦转入 `deleting`，同一事务内自动将其关联的待命 `starting | standby` 实例废止为 `releasing`，底层存储文件在全部关联引用与 `Instance` 确认到达 `released` 后执行物理回收。
5. **崩溃一致性与明确副作用边界**：
   - 跨宿主机物理副作用的状态跃迁均在单一事务内先持久化基线 `state`、在途操作标记 `pending_op`、资源预留及预分配的确定性 `target_id`（绑定至 `Idempotency-Key` 记录），待外部物理操作确认后再提交终态并清除 `pending_op`。
   - 未跨越首个不可逆物理副作用前的失败（含内部 `Standby Cache` 淘汰）可干净回退并释放幂等键（`Retryable`）；越过副作用边界后发生的超时、中断或进程崩溃一律将幂等记录封存为 `OutcomeUnknown`，禁止自动盲重放，由收敛流程依据宿主机物理事实推进至确定态后供调用方凭同一 `Idempotency-Key` 或 `target_id` 核实结果。
6. **纯 vsock 受控出站、凭据零明文跨境与同步审计**：
   - 微虚机不挂载任何 L3 虚拟网卡（无 `virtio-net` / TAP，宿主机不设客户机 IP 转发或动态 `nftables` 放通），出站模式仅支持 `none`（全隔离）与 `proxy`（唯一经 `virtio-vsock` 接入独立非特权 `silo-egress` 进程）。
   - 外部凭据以 `silo-egress` 公钥做信封加密（`SealedBlob`）：控制面仅持久化密文块，微虚机内仅注入无敏感语义的占位符与公开 CA 证书，明文仅存在于 `silo-egress` 内存中且仅对精确匹配的授权主机名注入（不支持通配符域名注入）。出站放行与凭据注入均以脱敏审计记录同步写入宿主机本地审计日志流为前置条件，审计落盘失败立即拒绝该次出站请求。

---

## 5. 核心操作语义

### 5.1 镜像与快照生命周期（`Import` / `Capture` / `Delete`）
- **`Image` 导入与删除（本机 UDS 运维面）**：`Import` 按 OCI 内容摘要幂等去重（并发同摘要导入合并），调度降权 `silo-unpack` 子进程解包构建只读 EROFS 层与启动包，校验通过后提交 `ready`（失败则清理暂存目录）；零引用的 `ready` `Image` 持久保留，不被后台盲目 GC。节点管理员显式 `Delete` 时，若仍存在非终结态 `Sandbox` 或未删除 `Snapshot` 引用则拒绝（`Conflict`），否则同一事务废止关联 `Standby Cache` 实例并转入 `deleting`，待关联 `Instance` 全部 `released` 后物理清理。
- **`Snapshot` 在线捕获（`Capture`）与删除（`Delete` / `TTL`）**：对同 `namespace` 的 `running` 沙箱，`Admission Gate` 短暂置为 `quiescing` 挂起新建流准入（保持 `generation` 不变），驱动 `guest/agent` 执行文件系统 `quiesce`（`sync` + `FIFREEZE`）后暂停 VMM vCPU，完成 COW 可写卷与内存/设备状态落盘及兼容性指纹校验，原子封存为该 `namespace` 私有的 `ready` `Snapshot`（支持可选内联 `expires_at`），随即解冻 VMM 与文件系统并恢复 `open` 准入。调用方显式 `Delete` 或 `expires_at` 到期时，无非终结态 `Sandbox` 引用则同一事务废止关联 `Standby Cache` 实例并转入 `deleting`，待关联 `Instance` 全部 `released` 后物理回收。

### 5.2 沙箱创建、分叉与待命缓存（`Create` / `Fork` / `Standby Cache`）
- **创建（`Create`）**：从公共就绪 `Image` 或同 `namespace` 就绪 `Snapshot`（前置校验宿主机兼容性指纹与锁定规格）创建 `Sandbox(gen=1)`。若 `Standby Cache` 中存在 `(source, shape, 兼容性指纹)` 精确匹配的 `Instance(standby)`，原子将其单向划归新 `Sandbox`（继承已占硬账本额度），解冻 vCPU 后执行完整卫生重置并绑定 `silo-egress` 策略与 `SealedBlob`；未命中时按需新建 `Instance`（空闲额度不足则按单实例短超时跳选同步抢占 `Standby Cache`）。激活就绪后提交 `running` 并开放 `Admission Gate(inst, gen=1)`。
- **分叉（`Fork`）**：以同 `namespace` 内 `running` 或 `paused` 的既有 `Sandbox` 为源，一步派生独立子 `Sandbox(gen=1)`，**不生成持久化 `Snapshot`**：
  - **父沙箱无损隔离**：前置预留子沙箱容量（不足则无损返回 `Exhausted`，绝不触碰父沙箱）。对 `running` 父沙箱，短暂静默暂停 VMM 完成可写卷与内存态 COW 派生后立即恢复运行（父 `generation`、活跃连接与租期不变）；对 `paused` 父沙箱，直接从其内部休眠快照 COW 派生，**不唤醒父沙箱**。
  - **继承与重置契约**：子沙箱锁定父当前规格，继承分支时刻的可写磁盘与内存/后台进程态，默认继承新建进程 `ENV`/`WORKDIR`/`USER` 与生命周期策略（`on_expire` / `auto_renew` / `wake_on_access`，支持请求覆盖）；分配全新 `sandbox_id`、`generation=1`、专属 `Instance` 与**全新独立起算的租期 `TTL`**（不继承父剩余倒计时），`Labels` 取请求传入值（不自动克隆父标签）；出站策略与 `SealedBlob` 按请求显式传入或显式声明继承同 `namespace` 父配置；完成含半开会话与套接字复位的完整卫生重置及出站绑定后开放 `Admission Gate(child_inst, gen=1)`。
- **内部待命缓存（`Standby Cache`，零对外操作语义）**：不作为公开资源暴露，仅由运行期 `(source, shape)` 供给热度信号与可选节点本地静态种子内生驱动。后台在非 `Draining`、无在途前台供给竞争且存在空闲容量预算时补充冻结 `Instance(standby)`：`Image` 源在零凭据与全拒绝出站下冷启动至 `guest/agent` 就绪握手后立即冻结 VMM vCPU，`Snapshot` 源加载机器状态后保持 VMM 冻结不放行执行（待命期零 CPU 消耗、零时钟漂移）；流量退潮或预算更替时按空闲 TTL / LRU 推入 `releasing -> released` 归还容量。

### 5.3 续期、策略更新、热重配与显式重启（`Renew` / `Update` / `Reconfigure` / `Restart`）
操作的生效范围与沙箱四层状态（身份 / 可写磁盘 / 内存与后台进程 / 活跃连接）及最小权限边界严格对应：
- **续期（`Renew`）**：仅延长/刷新 `Sandbox` 有效租期到期时间，保持身份、磁盘、内存进程、活跃连接、生命周期策略与 `Labels` 全部不变，不推进 `generation`。
- **元数据与生命周期策略更新（`Update`）**：更新 `Labels` 或生命周期策略（`on_expire` / `auto_renew` / `wake_on_access`），保持运行态、活跃连接与 `generation` 不变，与纯保活 `Renew` 权限正交分离。
- **在线热重配（`Reconfigure`）**：更新出站策略（`none | proxy`）、`SealedBlob` 凭据或后续新建进程的默认执行参数（`ENV`/`WORKDIR`/`USER`）。保留机器内存执行态与独立后台（detached）进程，不替换 `Instance`，亦不丢弃 `paused` 沙箱的内部休眠快照；若请求包含 vCPU/内存/磁盘等启动规格变更则无副作用前置拒绝（`InvalidInput`）。涉及出站策略或凭据变更时推进 `generation+1`（对 `running` 沙箱先将 `Admission Gate` 置为 `closed` 断流并吊销旧出站绑定，新绑定确认后开放 `(inst, gen+1)`；对 `paused` 沙箱持久化新配置与 `generation+1`，待后续唤醒恢复时生效）。
- **显式重启（`Restart`）**：保留 `Sandbox` 身份与可写磁盘数据，显式丢弃内存与全部进程状态，替换 `Instance`（支持原规格重启或应用新启动规格，磁盘只增不减）并推进 `generation+1`（同时作为 `paused` 沙箱客体异常或兼容性指纹失配时的弃内存保盘冷启自救路径）。升配时先预留净增容量差额（不足则无损拒绝）：对 `running` 沙箱，关闭准入与出站绑定后限时尝试客户机静默（卡死不阻塞停止），**仅在确认旧 `Instance` 专属 cgroup 彻底退出后**保留或 COW 派生其私有可写卷冷启动新 `Instance`（若旧实例超时未确认退出，禁止复用其磁盘以防双写损坏，旧实例转 `releasing`、沙箱置 `failed`；若旧实例已退而新实例启动失败，沙箱亦置 `failed`）；对 `paused` 沙箱，仅从其内部休眠快照提取磁盘层 COW 派生新 `Instance` 冷启动，新实例提交 `running` 后解除原休眠快照持有（启动失败则原休眠快照未释放，回退保持 `paused`）。

### 5.4 休眠、恢复、异常终结与显式销毁（`Pause` / `Resume` / `failed` / `Destroy`）
- **休眠（`Pause`）与恢复（`Resume`）**：`Pause` 立即关闭 `Admission Gate` 断流并吊销出站授权，经客户机 `quiesce` 与 VMM 暂停后封存全量状态为 `Sandbox` 内部持有的休眠 `Snapshot`，将 `Sandbox` 置为 `paused`（**保持 `generation` 不变**）并释放原 `Instance` 归还算力。`Resume` 校验宿主机兼容性指纹后预留算力、新建 `Instance`（新 `instance_id`）从内部休眠快照 COW 派生磁盘与内存映射恢复运行，完成完整卫生重置与出站绑定后提交 `running`（**保持 `generation` 不变**）、开放 `Admission Gate(new_inst, gen)` 并解除内部休眠快照持有。
- **不可恢复故障终结（`failed`）**：当 `running` 沙箱的底层 VMM 进程意外退出（客户机崩溃、VMM 异常或 cgroup OOM），或重配/重启在破坏旧运行态后因物理故障中止时，系统立即关闭 `Admission Gate` 断流、吊销出站授权，记录脱敏故障原因并将 `Sandbox` 置为 `failed`，关联 `Instance` 转入 `releasing` 推进物理清退与容量归还。
- **显式销毁（`Destroy`）**：对任意非 `destroyed` 态（含 `failed`）幂等终结 `Sandbox`——关闭 `Admission Gate` 断流并吊销出站授权，解除内部休眠快照持有，立即将 `Sandbox` 置为 `destroyed`，并将关联 `Instance` 转入 `releasing` 直至物理资源确认清退为 `released`。

### 5.5 工作负载接入（`OpenSession` / `OpenPort`）
- 系统提供面向结构化操作（`exec`/`pty`/`fs`）接入 `guest/agent` Workload 端点的多路复用受管会话流 **`OpenSession`**，以及面向沙箱内部 TCP 端口的原始字节流 **`OpenPort`**：
  - **准入授票与流桥接分离**：针对 `running` 沙箱，`core` 核验 `Admission Gate` 开放态、调用方 `namespace`/`Capability`、有效租期与匹配 `generation`，在 `(instance_id, generation)` 活跃连接组中登记可撤销句柄并返回已锚定的宿主机 Workload vsock 端点，由 `api` 传输层直连执行零业务状态字节桥接（高吞吐工作负载流不穿过 `core`）。底层 VMM 意外退出、休眠或代数切换时，`core` 即时触发连接组撤销断流。启用 `auto_renew` 且携带续期权限的访问按节流窗口刷新租期。
  - **按需唤醒（`wake_on_access`）**：访问未到期的 `paused` 沙箱且沙箱策略与调用方 `Capability` 均允许唤醒时，`core` 按沙箱合并并发唤醒请求执行一次 `Resume`（因 `generation` 不变，触发唤醒的同代受限 `Capability` 无缝通过新 `Admission Gate(new_inst, gen)` 校验）后放行建流。

### 5.6 崩溃恢复与资源回收
- **启动收敛（先于对外服务监听，初始 `Admission Gate` 全 `closed`）**：清理未完成导入或捕获的暂存产物；将越过副作用边界的未决幂等记录标记为 `OutcomeUnknown`；依据专属 cgroup、物理收据与 `pending_op` 全量核对未终结状态——归属已确认 `running`（`pending_op=none`）且专属 cgroup、收据及控制通道均存活一致的实例保持原 `generation` 重绑 `silo-egress` 并开放 `Admission Gate`（透明热收养）；基线为 `paused` 且内部休眠快照完好、仅中断于未提交唤醒或离线恢复尝试的，清退半成品 `Instance` 并无损回退至 `paused`；其余中断于活跃执行态已变更的在途操作或底层实例已退出/失配的，拒绝收养并将 `Sandbox` 置为 `failed`，关联 `Instance` 连同残留 `Standby Cache`（`starting | standby`）及 `releasing` 实例一并按专属 cgroup 推进物理清退（`releasing -> released`），不跨守护进程重启保留待命缓存态。
- **周期收敛与垃圾回收**：运行期按到期策略（`pause` 或 `destroy`，处于 `failed` 态的到期沙箱统一归入 `destroyed`）处理到期沙箱，并将 `expires_at` 到期且无活跃引用的 `Snapshot` 推进至 `deleting`；退避重试滞留 `releasing` 实例的物理清退（长期滞留实例纳入节点健康诊断告警）；在非 `Draining`、空闲容量充裕且无业务竞争时按供给热度与本地种子补充 `Standby Cache`，按空闲 TTL / LRU 淘汰冷门 `standby` 实例（节点进入 `Draining` 时拒绝新供给导入、停止预热并清空全部 `Standby Cache`）；对已处于 `deleting` 且关联 `Instance` 全部确认 `released` 的 `Image`、`Snapshot`（及已解除持有的内部休眠快照）物理回收底层存储文件与孤立 EROFS 层。

---

## 6. 系统拓扑、信任域与组件边界

### 6.1 进程与信任域
1. **主控守护进程（`silo`）**：独占控制面持久化状态库 `store` 与宿主机编排特权，承载协议接入与流桥接（`api`）、核心状态与账本协调（`core`）、存储调度（`storage`）及虚拟化编排（`runtime`）。
2. **低权限镜像物化子进程（`silo-unpack`）**：在降权隔离沙箱上下文中解包外部不可信 OCI 归档并构建只读 EROFS 文件系统，将归档解析攻击面与主控特权域隔离。
3. **非特权出站与凭据进程（`silo-egress`）**：独立低权限 OS 进程，独占 `SealedBlob` 信封解密私钥与 MITM CA 私钥，无宿主机内核管理特权、无 `store` 访问权；由 `silo` 核验 `Instance` 身份锚点后移交宿主机侧出站 vsock 端点权限，经受控本地 IPC 接收绑定与吊销指令，并将脱敏审计同步写入宿主机本地持久化审计日志流。
4. **每实例降权 VMM 隔离域（`cloud-hypervisor`）**：每个 `Instance` 独立运行于专属 `cgroup v2` 叶节点、仅含离线 `lo` 的空 `netns`、独立 `mntns`、jail/seccomp 与非特权 UID 下，无虚拟网卡设备，将潜在的客户机虚拟化逃逸封死在单实例宿主机内核围栏内。
5. **不可信客户机域（MicroVM `guest`）**：运行 `guest/init`（PID 1）与 `guest/agent`，仅经端口物理隔离的 `virtio-vsock` 暴露 `Control` 控制通道、`Workload` 工作负载通道及面向 `silo-egress` 的出站代理通道；客户机侧一切输出均视为不可信输入。

### 6.2 组件职责划分

| 组件 | 所在域 | 核心职责 | 边界约束 |
|---|---|---|---|
| **`core`** | `silo` 进程内核心状态域 | `Image`、`Snapshot`、`Sandbox` 与 `Instance` 全生命周期状态演进、`pending_op` 与 `generation` 推进、内部 `Standby Cache` 管理与短超时同步抢占、节点硬容量账本与可调度容量核算、事务级引用完整性与垃圾回收决策、`Admission Gate` 准入授票与连接组撤销、幂等记录、启动与周期收敛。 | 独占嵌入式状态库 `store` 读写权；不对外暴露 `Instance` 与 `Standby Cache`，不存储明文凭据，不承载工作负载数据流字节拷贝与 L7 出站代理转发。 |
| **`storage`** | `silo` 进程内存储机制 | 调度降权 `silo-unpack` 执行 OCI 解包与只读 EROFS 构建、按 `diff_id` 内容寻址层文件管理、快照载荷落盘封存与完整性校验、面向 `Instance` 的 reflink COW 可写卷派生/保留与物理目录清理。 | 无持久化状态（不访问 `store`），不参与引用保护或容量账本决策，不跨节点分发。 |
| **`runtime`** | `silo` 进程内虚拟化机制 | 基于冻结的 `Instance` 描述符驱动 Cloud Hypervisor 进程托管（含 vCPU 冻结/解冻与快照捕获/映射恢复）、jail/seccomp/降权 UID、专属 `cgroup v2` 隔离与限额、独立 `mntns` 与离线空 `netns` 隔离、宿主机侧 vsock 端点锚定与权限移交、经 `Control` vsock 驱动客户机激活/卫生重置/静默、基于专属 cgroup / 收据 / `pidfd` 的存活观测与以专属 cgroup 为边界的强杀清退校验。 | 无持久化状态，单一绑定 Cloud Hypervisor（不设多 VMM 抽象），不配置客户机虚拟网卡或宿主机 L3 转发，不接触凭据真值，不凭裸 PID 操作进程。 |
| **`egress`** | 独立 `silo-egress` 进程域 | `SealedBlob` 信封私钥与 MITM CA 私钥保管、每沙箱隔离 vsock 出站代理端点、域名白名单与 DNS 解析后 IP 守卫（阻断私网/环回/云元数据地址及 DNS Rebinding）、精确主机名凭据注入、宿主机本地同步落盘脱敏审计。 | 不持有宿主机内核特权，不访问 `store`，不支持通配符凭据注入或降级放通，不提供在线日志查询库。 |
| **`guest`** | 微虚机内不可信执行域 | `init` 挂载只读 EROFS 下层 + COW 上层根文件系统、收割僵尸进程并守护 `agent`；`agent` 按端口物理分离承载 `Control`（激活、含半开连接复位的卫生重置、`FIFREEZE` 静默刷盘）与 `Workload`（`OpenSession` 进程/PTY/文件受管会话与 `OpenPort` 内部端口流转发）。 | 无宿主机状态或配额权威，不持有虚拟网卡与真实外部凭据，`Workload` 流量不可触达 `Control` 通道。 |
| **`api`** | `silo` 进程内协议与流桥接边界 | 承载原生控制与流接入协议（TCP `Capability` 远程接入与本机 UDS `SO_PEERCRED` 运维接入）、身份认证与 `Principal(namespace, capabilities)` 提取、请求校验、凭 `core` 准入授票直连桥接宿主机 `Workload` vsock 字节流、三态错误语义映射与出口统一脱敏。 | 无业务持久化状态，不暴露 `Standby Cache` 控制，不承载 HTTP Preview 反代或第三方有状态兼容会话。 |

### 6.3 组件依赖与跨边界通道
- **进程内控制拓扑（`silo`）**：
  - `外部调用方 / 外置网关 / 本机节点代理` → `api` → `core` → `store` / `storage` / `runtime`
- **跨进程与跨虚机通道**：
  - `storage` → `silo-unpack`（受限子进程解包构建只读 EROFS）
  - `core` → `silo-egress`（本地受控 IPC 绑定/吊销策略与 `SealedBlob`；由 `runtime` 锚定移交出站 vsock 端点）
  - `runtime` ↔ `cloud-hypervisor` / `guest Control vsock`（VMM 生命周期托管与客户机控制握手）
  - `api` ↔ `guest Workload vsock`（凭 `core` `Admission Gate` 授票登记后直连桥接工作负载字节流）
  - `guest` ↔ `silo-egress`（经隔离出站 vsock 代理访问外部网络）
- **隔离约束**：`core` 是唯一读写持久化状态库 `store` 的组件；内部组件不反向依赖 `api`；`storage`、`runtime`、`egress`、`guest` 均无 `store` 访问权，且 `storage`、`runtime`、`egress` 彼此互不直连。

---

## 7. 错误模型、脱敏与恢复契约

### 7.1 错误层次与边界脱敏
- **引擎故障与客户机工作负载结果分离**：客户机内进程非零退出码属于正常执行结果而非引擎错误；准入通过后的客户机内部状态（如沙箱内目标端口未监听、客户机内目标路径不存在）作为工作负载流内状态传递，不混同于沙箱资源 `NotFound` 或宿主机节点 `Unavailable`。
- **出口统一脱敏**：对外错误响应与出站审计日志统一剥离真实凭据值、认证头（`Authorization`/`Cookie`）、完整上游 URL/Query、宿主机私有路径、内部存储语句与堆栈信息。
- **结构化诊断标识**：内部故障现场由 `(op, namespace, sandbox_id, instance_id, generation, cause)` 唯一归因。

### 7.2 副作用与恢复三态
所有跨越 `api` 边界的引擎错误均携带稳定的**错误类别码**与显式的**三态恢复属性**（不依赖有损的传输层状态码单独推断重试安全性）：
1. **`Retryable`（零业务副作用 · 可自动重试）**：失败发生在任何不可逆业务物理副作用之前（含内部 `Standby Cache` 淘汰），调用方或调度器可携原请求（及原 `Idempotency-Key`）按退避指示自动重试或改派其他节点。
2. **`NonRetryable`（零业务副作用 · 确定性拒绝）**：失败发生在不可逆业务物理副作用之前，但原样重发必然再次失败；调用方须修正参数、更新凭据、切换兼容节点或读取最新资源状态后再做业务决策。
3. **`OutcomeUnknown`（副作用未知 · 禁止盲目重放）**：失败或中断发生在跨越不可逆物理副作用边界之后（或底层物理状态无法确认），目标状态可能已生效也可能未生效；严禁生成新幂等键盲目重放，调用方须凭同一 `Idempotency-Key` 重查（返回收敛后的确定结果或预绑定的 `target_id`）或按 `target_id` 查询真实状态后再做补偿。

### 7.3 规范错误类别

| 错误类别 | 语义与触发条件 | 恢复属性 | 调用方恢复约定 |
|---|---|---|---|
| `InvalidInput` | 参数非法、规格越界、策略/密文格式错误，或请求包含当前操作不允许的字段（如向 `Reconfigure` 提交启动规格变更、请求缩减 `Restart` 磁盘大小） | `NonRetryable` | 修正请求内容后再发起。 |
| `Unauthenticated` | 缺失认证凭据、签名无效或 `Capability` 已过期 | `NonRetryable` | 刷新或获取有效 `Capability` 后发起。 |
| `Forbidden` | 已认证主体缺少对应细粒度授权（如凭仅限 `OpenPort` 的 `Capability` 调用控制接口、凭仅限保活 `Renew` 的 `Capability` 调用 `Update`/`Destroy`、凭禁止唤醒的 `Capability` 触发 `wake_on_access`、非本机节点管理员访问 UDS 运维接口） | `NonRetryable` | 权限不足，停止重试。 |
| `NotFound` | 目标资源不存在，或归属其他 `namespace`（认证后跨作用域访问统一反枚举为此类） | `NonRetryable` | 目标不可达，不暴露跨 `namespace` 资源存在性。 |
| `Conflict` | 资源当前状态不允许该跃迁（如对 `failed`/`destroyed` 沙箱发起运行态操作、删除仍被下游活跃引用的 `Image`/`Snapshot`）、`generation` 过期，或同一 `Idempotency-Key` 绑定了不同请求体 | `NonRetryable` | 先读取资源最新状态再决策（幂等键冲突需更换新键）。 |
| `Incompatible` | 镜像架构或 `Snapshot` 的 VMM/内核/CPU/客户机协议指纹与当前节点不兼容 | `NonRetryable` | 无法在本节点恢复内存态（对 `paused` 沙箱可调 `Restart` 弃内存冷启，或改从 `Image` 冷建 / 路由兼容节点）。 |
| `InFlight` | 相同 `Idempotency-Key` 与相同请求体的写操作仍在执行中 | `Retryable` | 保持原 `Idempotency-Key` 按退避指示重试以获取同一操作结果。 |
| `Exhausted` | 节点硬容量账本（算力或磁盘安全水位）在短超时同步抢占 `Standby Cache` 后仍不足以满足请求 | `Retryable` | 节点本身健康，可退避重试、缩减请求规格或改派其他节点。 |
| `Unavailable` | 节点处于排空态（`Draining`），或未跨越副作用边界前的瞬时故障（如远端镜像拉取网络抖动、准入排队超时） | `Retryable` | 确认无业务副作用，可按退避指示重试或将新流量切往其他节点。 |
| `OutcomeUnknown` | 越过不可逆物理副作用边界后发生超时、连接中断、进程崩溃，或宿主机物理状态观测不确定 | `OutcomeUnknown` | 禁止更换新键盲目重放；凭同一 `Idempotency-Key` 或预绑定 `target_id` 查询收敛后的真实状态再补偿。 |
| `Internal` | 未跨越不可逆物理副作用的未预期内部故障 | `NonRetryable` | 仅返回脱敏错误码与追踪标识，不作自动盲重试。 |
