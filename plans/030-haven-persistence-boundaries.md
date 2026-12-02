# 030：Haven 控制状态、运行文件与审计的持久化设计

**状态：阶段 1、2、3a、3b、3c、4a、4b、4c 与 5 已实施（见 [证据 1](evidence/030-stage-1-audit-identity.md)、[证据 2](evidence/030-stage-2-merged-relations.md)、[证据 3a](evidence/030-stage-3a-checkpoint-snapshots.md)、[证据 3b](evidence/030-stage-3b-direct-supply.md)、[证据 3c](evidence/030-stage-3c-warm-queue.md)、[证据 4a](evidence/030-stage-4a-cleanup-steps.md)、[证据 4b](evidence/030-stage-4b-business-holders.md)、[证据 4c](evidence/030-stage-4c-cost-holders.md) 与 [证据 5](evidence/030-stage-5-host-budget.md)）；普通与 integration 套件、定向 race 和静态检查通过，`just smoke`、真实 VM 与完整原生验收未运行，故状态为 IMPLEMENTED / VALIDATION_BLOCKED。** 本文描述目标设计与实施判据。当前契约仍见 [Engine 架构](../docs/architecture.md)、[持久工作流](../docs/durable-workflows.md) 和 [Store](../haven/store/README.md)。本设计承接 [029](029-haven-document-persistence.md) 和 [参考实现逐表对照](../docs/research/haven-schema-reference-comparison.md)。

## 决策

Haven 用一份 SQLite 保存决定**谁可以接续操作、谁拥有资源、谁承担额度、何时可以删除**的记录。Loom 和 VMM 直接消费的文件留在所属实例或产物目录。Sandbox token 按对象签发，出网凭据由独立来源提供，出网审计保存在独立、可轮转的追加式 JSONL。取消节点级长期签名密钥。选择存储位置时，先识别和该记录一起提交的其他事实，再核对资源目录消失后还有哪些读取者。

| 信息 | 权威位置 | 读取与提交边界 |
|---|---|---|
| 租户、Sandbox 当前状态、配置与 fence | SQLite | 配置仍是一个 JSON 文档，和 `settings_generation`、`fence_operation_id` 同属 `sandboxes`。配置接纳、撤权、写入和发布继续按原阶段推进。列表与鉴权只选所需列。 |
| 逻辑 VM、实例代际、当前网络安装 | SQLite | 按逻辑 VM 枚举仍需负责的各代及其 backing。网络安装记录在 VM 行，保留安装时的实例和原操作。 |
| Launcher 规格、VMM 配置、磁盘、RAM、设备与本机网络回执 | 所属 VM 的具体代际或运行目录 | Loom 写入和读取 `launch.json`、`config.json`、`network.json` 等文件。接管由 Haven 提供冻结身份，再由 Loom 核对该文件及现场资源。 |
| 镜像、快照与层缓存 | 产物字节和本机回执随产物保存，SQLite 保存发布目录和冻结的资源证明 | Haven 从库中选择已发布的身份。文件用于重验摘要、inode 或运行效果。可发布镜像的 manifest 同行存入 `images`。 |
| Operation、step、资源清理归属、路径删除权和历史回执 | SQLite | 已提交结果可在资源硬删后重放。清理归属随资源或对应 step，路径删除权、归属和额度按同一个事务交接。 |
| 快照发布、source lease、backing、租户额度与宿主占用 | SQLite | 直接从资源和工作流追查已登记的依赖与额度。读取失败或身份矛盾时保留责任。 |
| 可领取的预热 VM | 进程内队列 | VM 所有权和 claim 的交接持久保存。重启后按归属清理未领取成员并重新补池。 |
| Sandbox token | 私有凭据文件保存真值，`sandboxes` 保存用于鉴权的唯一摘要 | 每个 Sandbox 独立生成随机 token。授权交付从文件取回原 token，普通鉴权按摘要查找。 |
| Preview 凭据 | 本次 Haven 进程内的临时签名密钥 | 保留现有链接形状和授权范围。进程重启后，需要重新签发 Preview URL。 |
| Egress secret | SQLite 保存授权声明和不可变版本引用，独立凭据来源保存真值 | 工作流冻结版本引用，激活时解析并把真值交给宿主代理内存。 |
| Egress 审计 | 节点私有目录下的 `audit.jsonl` 和轮转归档 | 按 `tenant_id` 和 `sandbox_id` 检索。日志在资源删除后继续按审计保留策略可读。 |

同一资源允许同时有数据库记录和本机回执，两者各自回答一个可核验的问题。例如 `vms` 保存哪一个实例及操作有权安装和退休策略，`network.json` 记录 Loom 实际操作的设备。文件缺失、目录被替换或摘要不符时，按原工作流的未知或人工恢复语义处理。 [本机网络回执](../loom/host/network_linux.go#L71) · [网络实例绑定](../docs/network-policy.md#haven-activation-and-exact-retirement) · [实例接管](../docs/architecture.md#锁事务与生命周期)

```mermaid
sequenceDiagram
    participant H as Haven
    participant DB as SQLite
    participant L as Loom
    participant FS as 实例或产物文件
    H->>DB: 同事务固定原 step、候选、依赖和额度
    H->>L: 执行该 step 的精确资源效果
    L->>FS: 写入并同步本机产物或回执
    L-->>H: 返回现场观察或未知结果
    H->>H: 重核冻结身份、当前归属和现场证明
    H->>DB: 同事务发布结果并交接责任
```

如果文件已写但最后的 SQLite 事务未提交，就从原 step 续跑并核验该候选。未知目录仍只供诊断。若数据库引用的文件缺失，保留原责任，由相应工作流核验或拒绝恢复。 [捕获、恢复与 GC 契约](../docs/engine-integration.md)

## 出网审计与凭据

### 出网审计

沿用 Cocoon 的节点级 JSONL 与按大小轮转，沿用当前 Haven 的注入前持久记录。CubeSandbox 的请求日志与控制状态分离，也可作为独立日志的参考。 [Cocoon 轮转](../references/cocoonstack/sandbox/sandboxd/pool/journal.go#L54) · [CubeSandbox 请求日志](../references/cubesandbox/CubeEgress/nginx.conf#L203) · [Haven 注入契约](../haven/egress/README.md#L76)

- Haven 进程持有一个日志写入者，用日志自身的锁串行追加和轮转。日志及归档用私有文件权限。记录沿用脱敏字段，保留时间、租户、Sandbox、可选目标、方法、动作和原因。每次注入尝试一条记录。
- `inject` 在任何凭据头变更前完成追加和文件同步。日志写入、轮转或同步失败时返回现有 503。`allow` 和 `deny` 继续尽力记录。接入时保留现有数据面接纳、业务互斥和关闭保护。关闭等待已接纳的审计调用。
- 轮转让旧段成为保留期内的只读归档，之后打开新的活动段。发布新路径时同步父目录。重启若发现活动段最后一行未完成，只修复能确认的未完成尾部并保全完整行。完整行损坏或无法安全继续追加时报告日志异常，依赖审计的注入请求走现有 503。序号或轮转文件名须能在重启时避免覆盖已有段。
- SQLite 启动、恢复和接管只校验控制状态。移除 `journal` 表与本地 HMAC 链。当前链没有独立的可信链尾，设计目标采用可追查的注入尝试记录。日志的轮转大小与保留期由部署配置，本设计暂未指定数值。

**备份范围的变化需要一并评审。** 当前离线备份通过 `haven.db` 带走历史审计，并单独复制 `node.key`。目标备份包含 `haven.db`、可重新交付的 Sandbox 凭据文件和校验清单。备份在现有 writer lock 下按数据库中的身份与摘要检查文件，恢复到新私有目录时复核同一对记录。控制面备份持有可用的 Sandbox token，按凭据材料管理。审计另行归档，出网凭据来源负责自己的保留和恢复。人工 review 仅开元数据诊断。 [当前备份组件](../haven/store/backup_linux.go#L37) · [当前备份对审计的断言](../haven/integration/workflows/backup_test.go#L106)

### Sandbox token 与 Preview

- 首次业务交付前，为已接纳的 Sandbox 生成高熵随机 token。原操作先固定 Sandbox 身份，再在节点私有凭据目录为该身份排他写入 token，并同步文件和目录。在冻结交付的 SQLite 事务里登记唯一的 token 摘要。重启后，原操作继续使用已有的完整凭据文件。文件所有权或内容无法核验时停止交付，已提交摘要对应的 token 缺失时拒绝补发不同的值。凭据目录独立于 VM 和工作盘，跟随既有历史交付的保留期。
- 鉴权以 token 摘要查找唯一 Sandbox，继续限制作用域。`terminated` 的 token 仍仅可读取自己的历史操作。已授权的操作结果重放按固定 Sandbox 身份读取文件并核对摘要，返回原 token。参考 Cocoon 的按 Sandbox 随机签发，同时保持 Haven 的冻结交付。 [现有鉴权](../haven/authorization/authentication.go#L59) · [现有 token 交付](../haven/sandbox/delivery.go#L73) · [Cocoon token 签发](../references/cocoonstack/sandbox/sandboxd/pool/claim.go#L757)
- Preview 继续绑定租户、Sandbox、创建代次、端口和期限，签名改用进程启动时生成的临时密钥。每次请求继续检查租约、当前实例和数据面接纳。重启或恢复后重新签发链接。出网绑定和 Preview 连接池只在同一进程使用，可直接比较结构化的配置代次、socket 或其它现有实例身份，用确定性编码生成需要的内部查找键。 [Preview 接纳](../haven/dataplane/preview.go#L57) · [绑定安装](../haven/sandbox/activations.go#L277) · [绑定核验](../haven/dataplane/admission.go#L164)

### 出网凭据与操作重试

- `claim`、`configure` 等业务请求引用由宿主可访问的凭据版本。冻结的操作记录保存租户、Sandbox 或原操作作用域、调用者角色、凭据版本及其用途限制。代理激活时从独立来源读取该版本，把真值放入宿主内存。引用或租户归属不符时拒绝，版本暂不可用时由原步骤继续持有责任并等待重试。凭据版本引用的授权与保留覆盖仍需恢复的工作流。 [E2B 独立 secret API](../references/e2b-runtime/packages/api/internal/handlers/secrets.go#L111) · [Microsandbox 启动时解析凭据来源](../references/microsandbox/crates/network/lib/model/config/resolver.rs#L85)
- 幂等匹配比较冻结的业务参数、调用者身份和凭据版本。同键同版本接续原操作，改用另一版本由新的配置操作完成。使用普通结构化字段保存原调用角色，延续现有 `root` 历史可见性与 Sandbox token 限定。移除对含真值请求做 `request_mac` 的路径，不再通过重发 `claim` 或 `configure` 重新提交 inline secret 真值。凭据来源及输入字段是待评审的 API 变更。 [现有请求 MAC](../haven/operation/identity.go#L66) · [现有操作历史鉴权](../haven/operation/service.go#L66)
- 删除 `node.key`、`node_key_fingerprint` 和 store 的通用签名方法。既有 root token 与 TLS 的部署输入继续各自承担原职责。

## 快照、冷启动和预热供给

### 直接选择来源

- 冷启动请求指定已发布的镜像 digest 和 VM 规格。从快照创建或 fork 时指定 `snapshot_id`，在接纳事务中固定来源快照、归属和恢复材料。构建新的 golden snapshot 时由原构建 step 固定镜像、规格和 warmup。新产物使用新的 snapshot ID，已有承诺继续使用原 ID。
- 删除 `templates` 和 `template_versions`。模板名称、默认选哪份快照以及版本切换由调用方管理。预热目标由节点配置按租户和快照 ID 指定。如果以后有跨客户端的命名需求，再单独评审别名的职责。
- 公开 checkpoint 就是可供租户引用的快照，使用 `snapshot_id` 查找、fork 和取消发布。运行中的 Sandbox 执行 checkpoint 时捕获新快照，暂停中的 Sandbox 可以发布现有睡眠快照，无需唤醒或再复制。多次发布同一快照返回同一 ID。取消发布后，公开的 `snapshot_id` 入口停止接纳新的创建、fork 和预热请求。睡眠 Sandbox 仍能唤醒，已被接纳的 reader 和 clone 仍按原 lease、backing 及冻结输入核验。物理删除继续按既有使用者和 inode 证明推进。公开状态放在 `snapshots`，去掉 `checkpoint_bindings`。

现有业务入口以 template ID 领用，checkpoint 有单独 ID 和删除语义。实施时同步调整 HTTP、SDK、CLI 及契约测试。CubeSandbox 和 Microsandbox 的公开接口也直接用 snapshot ID。Cocoonstack 的 checkpoint ID 则直接定位导出的快照和元数据。 [现有 Sandbox API](../docs/sandbox-api.md) · [CubeSandbox 快照目录](../references/cubesandbox/pkgs/cubedb/migrate/migrations/postgres/20260814143000_create_snapshot_tables.sql#L13) · [Microsandbox 快照模型](../references/microsandbox/crates/db/lib/entity/snapshot.rs#L15) · [Cocoon checkpoint 发布](../references/cocoonstack/sandbox/sandboxd/pool/checkpoint.go#L167)

### 预热队列在内存，归属在数据库

池使用 `(tenant_id, snapshot_id)` 作为匹配键。补池 step 在启动 VM 前固定该键、候选和预算。就绪的预热 VM 加入进程内队列，仍保留原 VM 归属、代际和费用。预热保持 NIC off，租户凭据在分配后进入既有激活流程。

领取时从队列取候选，再在同一个 SQLite 事务中核对来源仍可供给、原 refill、当前实例及池归属，固定 claim，将 VM 转给目标 Sandbox 并交接额度。事务失败后只能将仍属于池、仍通过核验的候选放回队列。取消发布或移除预热目标时，仍属池的成员走同一回收流程。重启时，按数据库识别两类对象：仍属原池的已知 VM 走可信清理，已归 Sandbox 的 VM 按原 claim 接续。未知或未证实回收的对象继续占资源预算。清理和补池从持久身份续跑。可以删除 `pool_slots`。

借鉴 Cocoon 的内存队列和重启后补池。Haven 以原 refill 意图和精确 VM 归属选择待清理对象。 [Cocoon 补池](../references/cocoonstack/sandbox/sandboxd/pool/refill.go#L94) · [领取](../references/cocoonstack/sandbox/sandboxd/pool/claim.go#L49) · [重启清理](../references/cocoonstack/sandbox/sandboxd/pool/reconcile.go#L105) · [Haven 当前认领事务](../haven/sandbox/warm_claim_admission.go#L143)

## 所有权、依赖与清理

### VM 代际和资源依赖

- `vms` 记录逻辑 VM、当前实例、宿主 slot 和当前归属。当前网络安装记录并入此行，分别保存**当前实例**和**安装时的实例**，并保存安装 operation 和策略摘要。核对与清除使用安装时的身份。旧网络操作的历史证明和退役工作仍由原 step 保存。 [当前安装绑定](../haven/machine/direct.go#L139) · [旧代网络退役](../haven/machine/direct_workflow.go#L224)
- `vm_generations` 合并 `instances` 和 `resource_versions`，按原资源 step 固定实例、出生观测、磁盘证明和可选 RAM backing。当前每代最多一个 `memory-ranges` backing，将源快照、租户、路径和文件证明并入该代，保留按 `source_snapshot_id` 反查和活动路径唯一性。源数据可能早于 clone 消失，长期依赖从尚未回收的代际读取。 [代际写入](../haven/machine/generation.go#L55) · [Backing 交接](../haven/machine/restore.go#L347)
- `snapshot_source_leases` 继续保存正在读取源快照的 step，按 `(operation_id, step_key)` 约束一个 step 一个来源，并按快照反查。恢复完成后在同一事务释放读取 lease，将长期依赖交给 VM 代际。 [现有 lease 核验](../haven/gc/roots.go#L69)
- `images` 以 OCI digest 为唯一身份，同行表达正在导入、导入失败待清理或已发布。导入占用固定原 step 和输入摘要，成功后同行写入 manifest 和摘要，失败后保留占用直到可信清理。目录和供给查询只选已发布镜像。`image_manifests` 和 `image_intents` 因此并入 `images`，层缓存继续独立核验和回收。 [导入接纳](../haven/image/import_admission.go#L114) · [失败后释放占用](../haven/image/cleanup_workflow.go#L293)

### 清理责任随资源和 step

| 仍需完成的工作 | 权威记录 |
|---|---|
| 仍有资源行的关闭、退租或失败导入 | 对应 VM、snapshot、镜像或缓存记下正在清理及负责的原 operation/step。该归属阻止新的冲突操作。 |
| 未发布的半成品、资源行删除后还欠的工作、终态 operation 的后续清理 | 对应的清理 step 保存原工作流及证明、资源身份和接手的额度。需要独立推进的清理使用独立 step。一个原操作可交接多个目标，每项可以单独恢复。公开终态继续固定。 |
| 删除过程中路径归谁、核验哪些 inode | `deletion_claims` 按 `(operation_id, step_key, path)` 固定原目录及文件证明。当前路径占用以条件唯一索引保护。确认删除后释放占用，保留后续退额或核验所需的回执。 |

接手清理时，在同一事务固定接手 step 并更新原归属。调度从尚待推进的清理 step 和持久归属读取，保留清理优先级。文件缺失或效果未知时保留责任与额度。快照目录删除后仍有 backing 时，由清理 step 保留 capture 归属、镜像依赖和删除回执，末次代际回收再核验退额。阶段 4a 已按此把清理身份、状态与 witness 并入所属 step，并删除 `cleanup_intents`。Cocoon 在资源 tombstone 中保存清理，CubeSandbox 从资源表查依赖并保留待清理状态，Microsandbox 用隔离目录或硬链接固定删除目标。Haven 保留现有 inode 回执协议。 [CubeSandbox 依赖查询](../references/cubesandbox/CubeMaster/pkg/templatecenter/artifact_lifecycle.go#L48) · [CubeSandbox 清理计划](../references/cubesandbox/CubeMaster/pkg/templatecenter/snapshot_table.go#L225) · [Microsandbox 删除回执](../references/microsandbox/sdk/rust/lib/image/cleanup_journal.rs#L54) · [Haven 快照退额](../haven/machine/snapshot_retirement.go#L21)

### 移除两张通用关系表

GC 在同一个事务快照中从已发布目录、当前 Sandbox/VM 归属、代际 backing、在途 lease、冻结 step 和清理归属枚举具体持有人。`quota_resources` 仍记录每笔当前额度，以 `(tenant_id, kind, resource_key)` 唯一确定。租户用量只从这张表汇总。清理 step 固定接手的精确额度键和原分配身份，末次依赖释放后核验证明，再同事务退额。共享快照仍按租户和快照 ID 只占一笔。在途预算、批量 fork、预热 VM 的零 slot 和领用后的 slot 交接都要从已登记的身份复核。

切换时对照每类现有 holder 的写入、移交和释放，比较**具体身份集合**及退额决策。路径未知、查询失败或身份集合不完整时阻断回收。覆盖全部持有人后停止双写并删除 `resource_refs` 和 `quota_refs`。 [当前 GC 根核验](../haven/gc/roots.go#L20) · [Release 额度交接](../haven/machine/release.go#L225) · [配额责任](../docs/sandbox-api.md#durable-quota-responsibility)

## 宿主容量从资源和已接纳步骤重建

宿主准入仍需要计算磁盘、内存和 vCPU。使用同一个准入锁，在接纳事务中读取已有资源与责任，检查本次上界并冻结到原 step，提交后才执行。VM 的固定运行预算从仍由 Haven 负责的 VM 和冻结启动规格读取。同一逻辑 VM 的运行预算计一次，各代仍占用的磁盘或 backing 另按各自归属计算。捕获、restore、批量 fork、导入、staging 和缓存所需的临时峰值，从已接纳 step 及接手清理的 step 读取。文件系统已可见的占用可由实际统计承担，只有经过核验的落盘或移交才能缩减对应的未落地上界。落盘结果未知时继续算原上界。宿主 byte/inode quota 和 cgroup 限制继续保护真实使用量。

进程内汇总可以缓存。重启时先从持久状态和已核验现场重建，下次接纳才使用结果。对照现有表验证各阶段及并发场景的预算，尤其是 VM 跨 daemon 重启存活、同一事务里的批量预算交接、失败后的未清理资源，以及文件系统已见占用与未落地上界的计量边界。只有恢复后仍能保守复算每项责任，才删除 `host_capacity_reservations`。E2B 的 pause 实现可参考“可见用量加未落地预留”的划分，Haven 的在途责任继续可跨重启读取。 [E2B 磁盘准入](../references/e2b-runtime/packages/orchestrator/pkg/server/pause_disk_admission.go#L168) · [Haven 宿主容量契约](../docs/engine-integration.md#容量)

阶段 5 已按此交付（12 表，`user_version` 9）：删除 `host_capacity_reservations`，宿主预算改为同一次准入事务内的求和。`vms`、`operation_steps`、`snapshots`、`images`、`image_caches` 各带自己的 checked copy（`host_bytes`，以及 VM/step 的 `host_memory_mib`、`host_vcpus`），`quota.HostUsage` 一次读快照求和；`quota/queries.sql` 的 `SetStepHostCharge`/`ClearStepHostCharge`/`CountStepHostCharge` 取代 `Reserve`/`ReleaseReservation`/`TransferStorageReservation` 系列。详见 [证据 5](evidence/030-stage-5-host-budget.md)。

## 阶段 4 实施分解

阶段 4 删除的三张表都参与删除安全证明，不能按表名直接移除。先切换读取来源，再停止双写，最后删表；每一步都保留旧表供对照，失败时回到旧证明。执行顺序按依赖方向排列：

```mermaid
flowchart LR
  A[4a cleanup_intents] --> B[4b resource_refs]
  B --> C[4c quota_refs]
  A --> D[清理 step 成为唯一调度来源]
  B --> E[GC 根与删除证明从业务行枚举]
  C --> F[额度退还必须由业务持有者证明]
```

### 4a：清理责任跟随 step 与资源行

`cleanup_intents` 的每一条记录都必须能由已有 step 或资源行唯一重建：

| 现有 intent | 迁移后的权威记录 |
|---|---|
| `cleanup:<op>`（release） | `release` step 行上的 `cleanup_id`/资源身份/`cleanup_status`/witness hash |
| `discard:<op>` | `discard` step 行；被接手状态由源 step 的终态 receipt 与 discard step 的 link 表达 |
| `capture_discard:<op>` | `capture_discard` step 行及源 capture step 的冻结引用 |
| `snapshot_delete:<op>` | `snapshot_delete` step 行与 `deletion_claims` |
| `direct_retirement:<op>` | `direct_retirement` step 行；`armed`/`blocked` 保存在 `cleanup_status` |
| `supply:<op>`、`supply_cleanup:<op>` | failed/succeeded supply step 与独立 `supply_cleanup` step 行 |
| `import_work`、`image_cache` | `images`/`image_caches` 行的导入状态，加对应 cleanup step 行 |

查询替换规则：

- `GetPendingCleanupBody`、`CleanupBody`、`MatchingCleanupCount` 改为读取 cleanup step 的 `input_hash` 与 phase。
- `CountUnfinishedCleanupResource`、`PendingCleanupResourceOwner` 改为按 `candidate_resource_id` 与 cleanup action/status 查询 step。
- `ListPendingCleanupOperations` 改为按 cleanup action 与未终态 status 查询 step；GC 不再维护第二份待清理清单。
- 唯一索引 `active_image_collector`、`active_supply_collector` 改为 step 上的条件唯一性，或由「每个资源最多一个未终态 cleanup step」的同一查询保证。

4a 已按此交付：`cleanup_intents` 的列并入 `operation_steps`，`cleanup_id` 部分唯一索引取代主键，资源/状态查询与 collector 唯一索引改读 step；输入 hash 继续作为 witness。下一步 4b 删除 `resource_refs`。

### 4b：删除通用 `resource_refs`

先枚举每类 holder 的具体身份，再逐类替换读取：

| holder | 业务来源 |
|---|---|
| `vm` | `sandboxes.vm_id`/`vms` 当前归属、`vm_generations`、未终态 release/discard/capture step、warm 队列的 refill step 与 warm 引用（4b 前先把它并入 refill 状态） |
| `snapshot` | `snapshots` 证件行、`vm_generations.source_snapshot_id` 与 memory backing、`snapshot_source_leases`、未终态 backup/fork/restore step |
| `image` | 已发布/导入中的 `images` 行、`image_caches`、未终态 supply/build/import step |
| 临时存储 | 未终态 clone/capture/fork/import step 冻结的预算与文件证明 |

GC 从这些表枚举根，不再接受任意 `resource_kind/resource_id` 字符串。未知 step、缺失资源行或身份集合不完整时阻断，不推断为无引用。删除判据：`CountResourceHolders`、`ResourceHolderIDs`、`CountActiveSnapshotReferences` 等每个调用点都有业务查询替代，且对照测试对每类 holder 的具体 ID 集合一致。

4b 已按此交付（14 表，`user_version` 7）：`operation_steps` 增加 `image_digest`、`source_vm_id`、`source_operation_id` 三个窄类型列，`machine/holders.go` 与 `supply`/`gc` 的私有查询集中表达每类 holder；warm 未领取归属由 refill step、`link:clone` VM 身份、仍 `provisioning` 的 pool sandbox、缺失的 `warm_claim` anchor 与已接纳的 `supply_cleanup` 推导，领取交接就是 anchor 与 slot 赋值。sleep 绑定改为 `sandboxes.snapshot_id`（pause capture 安装，publish running 与 release 墓碑清空）。删除 `quota/inventory.go`、`quota/queries.sql` 的引用块与 GC `graphFence` 的引用校验；未运行 `just smoke`、真实 VM 与原生镜像门禁。下一步 4c 删除 `quota_refs`。

### 4c：删除 `quota_refs`

`quota_resources` 继续保存每笔当前额度。依赖不再存第二张表：

- `active_use`：由 sandbox 的 slot/模式、snapshot 的 sleep/publication 状态、VM 归属推导。
- `engine_dependency`：由未终态 step 的冻结预算、VM 代际 backing、source lease 推导。
- `cleanup`：由未终态 cleanup step 的接手额度键推导。

退额只在调用方完成对应业务证明后执行；`CountCostHolders`/`CountTenantCostHolders` 的每个调用点改为一个明确的业务持有者查询，不能用「旧表为空」代替证明。删除判据：每个持有者的写入、移交和释放都有直接来源；对照测试覆盖共享快照单笔额度、warm 零 slot 到 claim slot、fork 批量预算和末次 backing 释放。

4c 已按此交付（13 表，`user_version` 8）：`machine/custody.go` 以 `CostHolder` 与每类费用各一组私有查询表达完整集合与单个具名责任（slot 取 sandbox 状态与 release/discard step，`vm_disk` 取原 resource step 的 VM 归属，`snapshot` 取 publication/backing/lease/sleep，`pending_storage` 取冻结该预算的 step 及其后继 cleanup）；未知 kind、缺 operation 或 key 与 source 矛盾时返回错误而不是 0。删除 `quota/references.go` 与 `quota/queries.sql` 的引用块后，责任转移就是同事务的业务行更新：paused release 与被取代的 resume/pause 清空 `sandboxes.snapshot_id`，capture/fork/provision 在改变 step 状态后复核唯一 holder 再退休 staging 预算，release/discard/snapshot 完成在集合为空后才删费用。`quota_resources` 的 CAS 条件与租户用量语义未改。未运行 `just smoke`、真实 VM 与原生镜像门禁。阶段 5 已按此复算宿主预算。

### 验证与回滚

每张表删除前都要有：旧表与新读取的具体身份集合对照、重启后清理续跑、SQL 拒写保留责任、未知效果保留额度、GC 阻断与预算取消。对照不一致时停止删除并保留旧表；已删除后不提供运行时回退，开发库按 [Store 版本规则](../haven/store/README.md) 拒绝旧布局并保留现场。

## 目标 schema

从现有 **30 张** baseline 表收敛到 **12 张**，另计 Goose 的 `goose_db_version`。12 张是完成所有切换后的目标，实施阶段保留仍承担有效责任的旧表。 [当前 baseline](../haven/store/migrations/000000_baseline.up.sql)

| 范围 | 目标表 |
|---|---|
| 工作流与删除证明（3） | `operations`、`operation_steps`、`deletion_claims` |
| 租户与 Sandbox（2） | `tenants`、`sandboxes` |
| VM 与快照（4） | `vms`、`vm_generations`、`snapshots`、`snapshot_source_leases` |
| 镜像（2） | `images`、`image_caches` |
| 租户额度（1） | `quota_resources` |

| 现有表 | 去向 |
|---|---|
| `journal`、`node_key_fingerprint` | 审计写 JSONL，按用途替换签名后删除指纹。 |
| `sandbox_settings`、`sandbox_operation_fences` | 并入 `sandboxes`。 |
| `resource_links` | 并入 link 专用的 `operation_steps`，保留 child 到 parent 的反查索引。 |
| `instances`、`resource_versions`、`vm_memory_backings` | 合为 `vm_generations`。 |
| `network_policies` | 当前安装归属并入 `vms`。 |
| `image_manifests`、`image_intents` | 并入 `images`。 |
| `templates`、`template_versions`、`checkpoint_bindings` | 发布、领取和 fork 直接用快照身份。 |
| `pool_slots` | 可领取队列放内存，持久归属和已接纳的交接留在 VM 与 step。 |
| `resource_refs`、`quota_refs` | 从业务关系和原工作流读取。 |
| `cleanup_intents`、`host_capacity_reservations` | 清理跟随资源或原 step，宿主预算从资源和 step 复算。分别在运行路径完整切换后删除（4a 与 5 已交付）。 |
| `deletion_claims`、`quota_resources` | 保留现名。最后阶段不做纯内部改名：两者已分别承担删除回执与当前额度责任，改名不改变持久化边界；若以后需要对外命名，再单独评审别名。 |

按业务键硬删只表达当前占用的行。`DELETE` 匹配原所有者、实例或摘要，必要写入验证影响一行。保留 operation、冻结终态、`sandboxes.terminated` 和仍被读取的历史证据。FK 保护需要存在的业务身份，跨资源硬删后仍需核验的关系关联稳定的历史身份。保留真实字段 CHECK 和业务唯一性约束，清理使用显式事务交接。同步调整 SQL 检查中对物理删除的限制。 [历史回执读取](../haven/store/deletion.go#L69) · [SQL 检查](../scripts/check-sql.py#L25)

## 阶段 6：当前态硬删收尾

阶段 1–5 交付后退休写入仍是 `UPDATE ... SET deleted_at`，只有 images 导入占用行真正 `DELETE`。本阶段落实上段「按业务键硬删只表达当前占用的行」：删除 7 张表的 `deleted_at` 与 5 个 `active_*` 生成列，退休改为匹配原归属条件的 `DELETE` + `RequireOne`。决策来源是 schema 评审中用户明确的「可以硬删除，不保留软删除」。

### 逐表处置

| 表 | 处置 | 退休写入改为 |
|---|---|---|
| `vms` | 硬删；`id` 系统生成不复用，直接 `UNIQUE`；删 `active_id` 与 `current_vm_ids` | `DeleteStopped` → `DELETE ... WHERE id=? AND operation_id=? AND current_instance=? AND state='stopped'` |
| `vm_generations` | 硬删；删 `active_vm_id` 及其对 `vms(active_id)` 的 FK；`instance` 直接 `UNIQUE`，`memory_path` 保留 `WHERE memory_path<>''` 部分唯一 | `DeleteVersion` → `DELETE` 带原 `(vm_id,operation_id,step_key,instance)` |
| `snapshots` | 硬删；`id` 直接 `UNIQUE`；删 `active_id` | `DeleteSnapshot` → `DELETE` 带全部冻结身份条件 |
| `snapshot_source_leases` | 硬删；删 `active_snapshot_id` 及其对 `snapshots(active_id)` 的 FK | `DeleteSourceLease` → `DELETE` 带原 `(snapshot_id,operation_id,step_key)` |
| `quota_resources` | 硬删；无退休行后 `UNIQUE(tenant_id,kind,resource_key)` 直接约束；删 `active_resource_key` | `DeleteCost`/`DeleteCostAtKey`/`DeleteMatchingCost` → `DELETE` 带原金额与来源 |
| `image_caches` | 硬删；`(builder,diff_id)` 直接 `UNIQUE` | `DeleteCache` → `DELETE` 带原 `(builder,diff_id,source_operation_id)` |
| `deletion_claims` | **不删行**：回执是被读取的历史证据（`ReadDeletionHistory` 明确独立于当前认领读取），没有「删除」可硬。`deleted_at` 的实质是认领失效标志，改列 `claimed INTEGER NOT NULL DEFAULT 1`（1=该路径的当前独占认领，0=已核验结算的历史回执）；`current_deletion_paths` 改 `WHERE claimed=1`；`RetireDeletionReceipt`/`DeleteMatchingReceipt` 改 `SET claimed=0` 匹配原 `receipt_hash`；`LiveDeletionHash` 改 `WHERE claimed=1` |
| `sandboxes` | 已是 `terminated` 状态机，无 `deleted_at`，不动 | — |

### 退休后读取者改道

三处生产路径刻意读退休行，硬删前必须改道：

1. **`CountCaptureOwner`**（capture_proofs、snapshot_retirement、snapshot_delete_workflow、restore）：退休快照行的原 capture 归属证明。capture step 的冻结输入已含 `request.tenant_id` 与 `snapshot` 记录（`CaptureInput`），改为读取原 capture operation 的冻结输入核对 `(snapshot id, tenant)`，并要求该 operation 为成功终态。
2. **`SnapshotPublicationByID`**（checkpoint 投影的 fork-by-id 回退，`sandbox/lifecycle_checkpoint.go`）：快照行硬删后 `GetSnapshot` 返回 `sql.ErrNoRows`，与今天退休行 `published=0` 殊途同归（调用方同样映射为 `sql.ErrNoRows`）；确认错误映射即可，无行为变化。
3. **`SumImportCacheBytes`**（`verifyImportCharges` 的 landed 求和，不过滤 `deleted_at`）：删除该查询。复用其他 import 缓存的层带 witness 但从未从本 import 预留扣减，按冻结 layers 求和会高估；改为 `imageImportState.FundedBytes` 在本 import 插入 `image_caches` 行的同一事务单调累加，`transitionImport` 守卫不许回退。

`loadImageCacheInTx` 本来就要求活行（`countCacheHostCharge==1`），硬删后语义不变，只去掉过滤条件。

### FK 与索引

沿用已确认的 FK 政策：FK 只指 append-only/immutable 表（`operations`、`operation_steps`、`images`），current-state 表无入向 FK。删 `vms.active_id`、`vm_generations.active_vm_id`、`snapshots.active_id`、`snapshot_source_leases.active_snapshot_id`、`quota_resources.active_resource_key` 五个生成列与附属双索引；条件唯一改为普通唯一（无退休行后全部行都是当前行）。baseline 仍是 v0，不做旧库迁移；旧布局库由启动 probe 明确拒绝，走人工恢复。

### 测试、检查与文档

- 原子性触发器 `UPDATE OF deleted_at`（`vm_responsibility_test`、`vm_lifecycle_test` 的 quota_resources/vm_generations/vms/deletion_claims）改拦 `DELETE`；deletion_claims 改拦 `UPDATE OF claimed`。
- `quota/cost_test.go` 的 `deleted_at IS NOT NULL` 断言改为行不存在断言；其余测试中 `deleted_at IS NULL` 的存活过滤随列删除移除。
- `scripts/check-sql.py` 的 `DELETE FROM` 边界描述同步：当前态行按业务键硬删是常规退休路径，不再是例外。
- `haven/store/README.md`（软删段、`DELETE FROM` 边界段）与 `haven/quota/README.md`（责任退出条件表的 `deleted_at` 行）同步改写；实施证据记入 `evidence/030-stage-6-hard-delete.md`。

## 分阶段交付与验收

| 阶段 | 结果 | 最窄验证 |
|---|---|---|
| 1. 审计与按用途替换节点签名 | 28 表。审计接入 JSONL，替换 token、Preview、请求身份和出网绑定后删除 key 与指纹。 | 注入先同步落盘，失败 503 且无上游请求，轮转与重启恢复。覆盖凭据文件写入后事务失败、历史 token 重放、重启后重新签发 Preview、同键异版本冲突、凭据恢复及离线备份与 review。 |
| 2. 合并直接存储关系 | 20 表。合并配置和 fence、link、VM 代际与 backing、网络安装记录、镜像 manifest 和导入占用。按历史证明准备当前态硬删。 | 核验原配置 fence、link 反查、旧实例网络回调、lease 到 backing、最终 backing 枚举、导入失败后 digest 独占和目录发布。 |
| 3. 供给直接使用来源 ID | 16 表。去掉模板、模板版本、checkpoint binding 与池位表。3a（checkpoint binding，19 表）、3b（模板，17 表）与 3c（池位，16 表）已交付。 | 冷启动和快照创建使用明确来源。覆盖暂停时发布与取消发布后仍可唤醒、多 fork 共享源、切换快照后仍兑现旧 claim、并发领池和重启后的已领取与未领取分类。 |
| 4. 清理归属与依赖切换 | 13 表。删除 `resource_refs`、`quota_refs`、`cleanup_intents`，完成依赖旧表的硬删改造。4a（`cleanup_intents`，15 表）、4b（`resource_refs`，14 表）与 4c（`quota_refs`，13 表）已交付。 | 核对 GC 根和额度持有人身份。覆盖终态后的清理重启、snapshot 目录硬删仍保留 backing 和额度、末次 backing 释放、原 inode 核验、失败半成品、清理移交拒写和未知结果。 |
| 5. 宿主预算复算 | 12 表。预算可从资源和工作流核对后，删除宿主预留表。已交付：12 表、`user_version` 9，删除 `host_capacity_reservations` 与 `quota.Reserve` 系列。 | 验证两项并发预留不能用同一份容量、跨 daemon 重启的存活 VM、导入或复制落盘后重启、部分效果和批量 fork 峰值。已覆盖并发接纳、重启存活 VM、导入落盘、fork 峰值与中断恢复；原生/真实 VM 门禁未运行。 |
| 6. 当前态硬删收尾 | 12 表不变。7 张表去 `deleted_at` 与 5 个 `active_*` 生成列，退休改 `DELETE` 带原归属 CAS；deletion_claims 改 append-only 回执 + `claimed` 认领标志；三处退休读取者改道。已交付，见 [证据 6](evidence/030-stage-6-hard-delete.md)。 | 核验 capture 归属改道、退休 CAS 精确一行、崩溃注入点重启续跑不补造历史行、备份不再含退休行、原子性触发器拦 `DELETE`。普通套件、integration 与定向 race 通过；两条 image 失败为既有原生缺项，base 复现相同。 |

各阶段在默认 dev shell 下生成并校验 SQL，再选覆盖行为的测试。原生镜像、跨 UID 与真实 VM 验收按现行 runner 输入和权限报告。 [验证入口](../README.md#build-and-local-verification) · [Runner 边界](../scripts/README.md)

阶段 1 至 5 曾以递增的 `PRAGMA user_version` 区分开发布局。当前发布前基线固定为 0，只读 probe 按嵌入的 baseline 核验已有库的实际布局。备份格式由备份契约单独管理。原数据库、密钥和备份保留供人工恢复。 [当前初始化](../haven/store/migrations.go#L14) · [现有人工恢复](../docs/haven-control.md#统一离线备份与恢复)
