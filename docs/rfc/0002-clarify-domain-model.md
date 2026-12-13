# RFC 0002 — Clarify Domain Model

- **状态**　已实现。保留 `/v1` 资源路径，独立创建检查点的语义见 [Sandbox API](../sandbox-api.md#同一次暂停中保存多个检查点)。数据库保持 `000000` baseline，见 [Schema 演进](../silo-control.md#schema-演进)。
- **实现基线**　`2673bed0`
- **关联决策**　[RFC 0001](0001-provisioning-and-snapshot-semantics.md) 的供给阶梯、租户隔离、独立资源路由和移除原地 Rollback 继续成立。本提案修订快照分类、暂停时创建检查点的语义和供给方式的表达。

## 1. 要解决的问题

一个 Sandbox 暂停后，租户创建检查点 A，删除 A，再创建检查点 B。A 和 B 应该拥有相同的 ID 吗？删除 A 后，谁负责保留恢复 Sandbox 所需的数据？

在基线 `2673bed0` 中，`publishPausedSnapshot` 在休眠快照上设置 `published=1`，删除检查点时若 Sandbox 仍引用该快照，就清除该标志。再次发布会复用原 ID。两次创建之间若没有删除，系统还会合并 TTL。检查点的创建时间取自底层捕获记录。这个选择让暂停时的发布无需唤醒 VM，但也让租户资源的身份和生命周期取决于捕获时机。

**提议让 A 和 B 持有不同的 Checkpoint ID，共享同一个 Snapshot。** Sandbox 也独立引用这个 Snapshot。删除 A 只移除 A 的引用。整个过程只捕获一次，创建检查点无需启动 VM 或复制文件。

这个例子决定了模型的边界。资源负责身份、授权和保留期限，Snapshot 负责保存可恢复的状态，供给策略负责选择怎样交付 VM。

## 2. 领域词汇

| 名称 | 定义与身份 | 谁决定它何时结束 |
|---|---|---|
| Image | 以摘要标识的静态启动镜像 | 节点镜像管理 |
| Sandbox | 租户持有的执行环境。Pause 和 Resume 前后保持同一身份，底层 VM 可更换 | 租约策略或 Release |
| Template | 从 Image、Shape 及可选 Warmup 构建的可复用起点，拥有独立 `tpl-*` | 租户删除或模板 TTL |
| Checkpoint | 租户显式保存的某个 Sandbox 的时间点状态，拥有独立 `ckpt-*` | 租户删除或检查点 TTL，与源 Sandbox 是否存活无关 |
| Snapshot | 一次捕获产生的不可变 VM 状态，包含恢复所需的 manifest、内存、磁盘及设备状态，内部 ID 为 `snap-*` | 最后一个持久引用和在途读者消失后由 GC 回收 |
| BootCache | 系统按 `(image digest, shape)` 维护的启动缓存条目，指向可重建的 Snapshot | 暖池目标和宿主兼容性 |
| Warm VM | 已启动、未绑定租户、可供一次认领的 VM | 暖池维护器或认领事务 |

**Template 和 Checkpoint 以来源区分。** 两者都可反复派生新 Sandbox。Template 表达构建结果，Checkpoint 保留源 Sandbox 的身份和捕获状态。即使没有 Warmup，租户构建的 Template 仍归租户所有，不能作为节点的 BootCache。

**Pause 和 Fork 描述用途。** Pause 保留恢复同一 Sandbox 的引用。运行中 Fork 临时持有一次捕获，暂停中 Fork 复用休眠引用。两者都不创建租户 Checkpoint。Snapshot 和 BootCache 没有独立的租户路由或管理 CRUD。

```mermaid
flowchart LR
    Image -->|租户构建| Template
    Image -->|暖池维护| BootCache
    Sandbox -->|租户保存| Checkpoint
    Template -->|持久引用| Snapshot
    BootCache -->|持久引用| Snapshot
    Checkpoint -->|持久引用| Snapshot
    Sandbox -->|暂停期间持久引用| Snapshot
    Fork -.->|操作期间 Pin| Snapshot
    Snapshot -->|恢复| VM
    VM -->|绑定| Sandbox
```

图中节点表示类型。每个 Snapshot 只有一个计费归属，系统与租户之间、不同租户之间均不共享同一份私有捕获。这里的共享仅指复用已持有的状态，不引入内容去重。

## 3. 资源契约

保留 [Sandbox API](../sandbox-api.md) 中的资源路径和来源互斥规则。公开请求只接受相应的业务 ID。错误类型、内部 ID、已删除、已过期和其他租户的对象在资源查询中统一表现为 `404`。恢复旧状态仍通过 Claim 或 Fork 创建新 Sandbox，不改变原 Sandbox。

### 3.1 创建检查点

| 操作 | 基线 `2673bed0` | 已实现语义 |
|---|---|---|
| 对运行中 Sandbox 创建 | 捕获并发布，使用捕获 ID | 捕获一次，创建引用该产物的 Checkpoint |
| 对暂停中 Sandbox 创建 | 发布休眠快照 | 仅插入 Checkpoint，引用休眠快照 |
| 同一次暂停期间再次独立创建 | 复用 ID，合并有效期 | 分配新 ID，独立计算 TTL |
| 删除后再次独立创建 | 原 ID 可能再次可见 | 旧 ID 永久失效，新 ID 引用相同内容 |
| `created_at` | 捕获记录的创建时间 | 业务资源创建时间，捕获时间保留在 Snapshot |

独立创建指未提供幂等键或使用新键。沿用现有幂等保留期和冲突处理。同键同参重放返回原操作结果，即使该资源随后已删除，也不会重新创建它。客户端需要查询当前状态时使用 GET。

资源 TTL 从该资源创建时计算，`0` 表示永不过期。到期即停止新访问，后台清除过期引用。已接纳的 Clone 可在 Pin 保护下完成。删除或过期不会影响其他引用的有效期。源 Sandbox Release 后，Checkpoint 仍可派生，`source_sandbox_id` 仅记录来源，不能级联删除 Checkpoint。

### 3.2 同一次暂停的完整示例

| 操作 | Sandbox 休眠引用 | 可见的 Checkpoint | `snap-X` 能否回收 |
|---|---|---|---|
| Pause，捕获 `snap-X` | X | 无 | 否 |
| 创建 A，有效期 60 秒 | X | A → X | 否 |
| 创建 B，永不过期 | X | A → X、B → X | 否 |
| A 过期并清除引用 | X | B → X | 否 |
| Resume 成功 | 无 | B → X | 否 |
| 删除 B | 无 | 无 | 最后一个在途 Pin 释放后可以 |

Resume 失败时保留休眠引用。若删除 B 后还有该 Sandbox 的已启动克隆，克隆依靠自己的存储链接继续运行，见[宿主存储契约](../engine-integration.md)。

## 4. 供给语义

`POST /v1/claim` 接受 Image 或 Template。`POST /v1/checkpoints/:id/claim` 单独按检查点 ID 派生一个 Sandbox。两个入口共享预留和启动流程，检查点始终使用 clone。

分别记录操作（Claim、Fork、Resume）、逻辑来源（Image、Template、Checkpoint、Sandbox）和 VM 获得方式（`cold`、`clone`、`warm`）。`cold` 代表从镜像引导，`clone` 代表从 Snapshot 恢复新 VM，`warm` 代表绑定已有 VM。

| 操作与来源 | 可选执行方式，按优先级排列 | 必须保留的语义 |
|---|---|---|
| Claim Image + Shape | warm → clone BootCache → cold | 缓存只由后台构建。无兼容缓存可冷启 |
| Claim Template | warm → clone | 只能使用该租户该模板的状态 |
| Claim Checkpoint | clone | 精确恢复该时间点，不使用暖池 |
| Fork Sandbox / Template / Checkpoint | clone | 1–32 个独立分支，共享源捕获，整批交付 |
| Resume Sandbox | clone | 保持 Sandbox 身份和首次供给记录 |

降级发生在资源预留阶段。已经提交分配后启动失败，按现有失败清理流程处理，不在同一请求中隐式重新分配。缓存失效时同时停止接受依赖该条目的 Warm VM，随后由维护器退役和补建。

保留 `sandboxes.provision_source` 的 `cold | clone | warm | fork`。创建行时 Claim 写入实际方式，Fork 固定写入 `fork`。Resume 不改该列。[Catalog](../../internal/sandbox/catalog.go) 和创建响应均直接返回持久值，重启后无需依赖审计、幂等记录或当前 VM 推断来源。[Fork](../../internal/sandbox/fork.go) 通过克隆启动分支，供给来源仍记录为 `fork`。

### 4.1 BootCache 失效与补建

`MaintainWarmPool` 在计算可用容量前检查目标键、镜像、规格、宿主 `Compatibility` 和 manifest 摘要。维护器和 Claim 均[从磁盘读取并校验 manifest](../../internal/store/snapshot/store.go)。Claim 探测到失效时也跳过该条目及其 Warm VM，按 Image 路径降级。

1. 对确认不兼容、文件缺失或校验失败的条目，在写事务中按 `(pool_key, 旧 snapshot_id)` 条件删除映射，将仍未领取且依赖旧产物的 Warm VM 标记为 `deleting`，按 §5.1 解除旧引用。若条目已被替换则放弃旧检查结果。临时 I/O 错误只暂停本轮使用并告警重试，不据此销毁缓存。
2. 提交后清理旧 VM 和可回收文件。已接纳的 Clone 由 Pin 保护。补建或认领在提交时必须匹配当前映射，已在启动中的旧 Warm VM 完成时重新核对，失配即退役。
3. 目标仍存在时由维护器重建，按键唯一约束在新产物转为 `ready` 的事务内插入映射，再补 Warm VM。竞争失败或目标已移除时回收未采用的产物。重建失败保留缓存缺失状态，下轮重试，期间 Image 可冷启。租户 Template 损坏不得以镜像替换。

## 5. 持久化边界

下表只列与身份和生命周期有关的列。状态目录、捕获暂存、摘要、预算和错误恢复字段继续由各自的存储契约管理。

| 表 | 核心字段 | 约束 |
|---|---|---|
| `snapshots` | `id, tenant_id, state, image_digest, vcpus, memory_mib, disk_mib, manifest_sha256, storage_mib, host_bytes, created_at` | `capturing → ready → deleting`，失败可从 `capturing` 进入 `deleting`。`tenant_id` 为空仅限系统产物 |
| `templates` | `id, tenant_id, snapshot_id, created_at, expires_at` | 引用本租户的构建结果 |
| `checkpoints` | `id, tenant_id, source_sandbox_id, snapshot_id, created_at, expires_at` | 来源必填，允许多条记录引用同一 Snapshot |
| `boot_caches` | `pool_key, snapshot_id` | 每个镜像和规格最多一个可用条目，仅引用系统产物 |
| `sandboxes` | `suspended_snapshot_id, provision_source` | 休眠引用替代 `snapshot_id`，暂停时必须持有，恢复成功或终止时置 `NULL`。保留首次供给值，含 `fork` |
| `vms` | `backing_snapshot_id, memory_path` | 保留 VM 启动来源和独立内存链接。来源 ID 仅供追踪和暖池匹配，不作为永久保活引用 |

`templates`、`checkpoints`、`boot_caches` 的 `snapshot_id` 均为 `NOT NULL REFERENCES snapshots(id) ON DELETE RESTRICT`。`sandboxes.suspended_snapshot_id` 使用相同外键，允许 `NULL`，无休眠引用时写入 `NULL`。为四列分别建索引。外键阻止悬空引用及误删，写事务另行验证 `ready` 和归属。`vms.backing_snapshot_id` 不加该外键。离线检查执行 `PRAGMA foreign_key_check`。

捕获时写入镜像摘要和三个规格字段，转为 `ready` 前与封存的 manifest 核对，之后不可变。Template 和 Checkpoint 的 GET/List 在一条查询中关联 Snapshot，按归属、状态和 TTL 过滤并投影 Image、Shape。并发删除时允许返回查询时刻的结果或缺失，不再依赖删盘中的文件。[ActiveReferences](../../internal/sandbox/reconcile_gc.go) 和暖池规格匹配直接读列。实际恢复仍需验证 manifest 和兼容性。

从 `snapshots` 移出 `kind`、`published`、`source_sandbox_id`、`pool_key` 和业务 `expires_at`。存储层只校验物理格式、身份、完整性和恢复兼容性。业务类型不再决定 manifest 格式或文件目录。存储层用 `SealAndCommit` 原子提交文件，业务层使用 Create、Delete、Expire。

### 5.1 捕获、引用和回收

**捕获与接纳。** 捕获分两步完成。

1. 在写事务内计入预算并插入 `capturing`。同一 BootCache 键的并发构建在控制面合并，最终以唯一键决定归属，竞争失败的产物进入回收。
2. 事务外捕获并封存文件。在同一写事务内转为 `ready` 并建立首个持久引用。临时 Fork 在转为 `ready` 前取得 Pin，直至所有分支完成读取或失败退出。暂停中创建 Checkpoint 则在事务内复核 Sandbox 仍暂停且引用未切换，直接建立新引用。

**读取与预留。** SQLite WAL 允许普通读事务看见尚未提交删除前的 `ready`。Pin 保护文件寿命，接纳顺序由[串行写事务](../../internal/store/store.go)决定。

1. 事务外解析候选 ID。需要提前读文件时，在写锁保护下复核映射及 `ready` 并取得 Pin，再于事务外校验 manifest。无需预读时可直接在预留写事务中取得 Pin。等待写锁时不持有 Pin 表的互斥锁。
2. **在预留 VM 或整批分支的同一写事务内**，以事务内当前时间复核权限、有效期、归属、来源仍指向候选 ID、产物仍为 `ready`，并核对预读的摘要。Claim Template/Checkpoint、从两者 Fork 均按业务 ID 查。Resume 和暂停中 Fork 核对 Sandbox 状态与休眠引用。运行中 Fork 核对受 Pin 保护的本次临时产物。Image Clone、暖池认领与 `MaintainWarmPool` 补建核对目标条目、规格及实际 backing，禁止按镜像领取模板 VM。
3. 删除先提交则拒绝旧候选，只有 Image 可按 §4 降级。预留先提交则允许已接纳操作完成。所有错误路径释放 Pin，成功时保留至最后一次文件读取结束。Resume 在恢复读取完成后、提交清除休眠引用前释放自身 Pin，此时休眠引用仍在，避免自己的 Pin 延迟释放额度。临时 Fork 在所有分支结束后释放自身 Pin 并复核回收条件。

**解除引用与标记删除。** DeleteTemplate、DeleteCheckpoint、Resume、Release、[隔离清理](../../internal/sandbox/quarantine.go)、缓存退役或替换、TTL 清理和孤立产物回收共用 `retireSnapshotIfUnusedInTx`，即在调用方写事务内判断该产物能否退役。不得在解除引用提交后另开事务标记。

1. 调用方移除或切换自身引用。Resume 同时提交新 VM，失败则整个事务回滚。前台路径在同一事务内清除该 `snapshot_id` 下所有已到期的 Template 和 Checkpoint 行，避免已不可见的引用继续占用额度。后台批量清理只删除 §5.3 本批选中的行。
2. 对受影响的每个 ID 复核四类持久引用。若均为空、`!Pinned` 且仍为 `ready`，立即更新为 `deleting` 并返回待清盘 ID。仍有引用或 Pin 则保留 `ready`，最后一个 Pin 释放后由 GC 重查。任何路径均不得向 `deleting` 增加引用。
3. 提交成功后前台尽力清盘，删盘前再次检查 Pin，成功后再删行。清盘失败保留 `deleting` 供 GC 幂等重试，不回滚业务结果。后台清盘使用 §5.3 的产物预算。扫描结果仅供筛选，禁止据此直接删盘。

### 5.2 计费

沿用[租户用量查询](../../internal/tenant/queries.sql)按非 `deleting` 的 Snapshot 行累计 `storage_mib`，保留独立的 Sandbox 和构建 VM 预算。增加引用不重复收费，最后一个持久引用解除且无其他 Pin 时，**同一提交即释放对应租户额度**，后续请求无需等待清盘或下一轮 GC。仍有在途 Pin 时继续计费至 GC 标记 `deleting`。系统缓存仅计入宿主预算。`host_bytes` 不随业务引用数放大。

独立 Checkpoint 会增加元数据数量。存储配额无法约束同一暂停状态产生的大量引用。是否增加每租户资源数量上限列为评审项，本文不设未经测量的默认值。

### 5.3 GCReport 与 Batch

沿用 [GC 服务](../../internal/gc/gc.go)的默认 64、上限 1024。`Batch` 限制 Sandbox 收集器的候选项总数，镜像、凭据和幂等键清理仍按各自规则处理。按待删 VM、过期业务引用、可清盘产物的顺序共享余额。各类按稳定顺序处理，过期引用按到期时间、类型、ID 排序。每个候选消耗一项，失败或延后也计入。

| `GCItem.Kind` | `ID` | 何时计入 `Collected` |
|---|---|---|
| `template` / `checkpoint` | 业务 ID | 已清除该过期引用，即使其他引用或 Pin 仍保留产物 |
| `snapshot` | 物理 Snapshot ID | 文件和行均已清除。仅标 `deleting` 不算清盘成功 |
| `vm` | VM ID | 沿用现有 VM 清理规则 |

过期引用与物理产物分别报告，替代旧的 `snapshot` 搭配业务 ID。每项进入 `Candidates`，实际执行中复核失败、清理失败或受阻的候选进入 `Deferred` 并附原因。仍被其他引用保留的产物不列为清盘候选。`dry_run` 仅填候选，不写库、不删文件，按相同预算模拟移除已选引用，再推导可回收产物，按物理 ID 去重。

例如 A、B 均过期且只引用同一个 X，没有其他引用或 Pin。`Batch=1` 时第一轮清 A，第二轮清 B 并在同一事务标 X 为 `deleting`，第三轮清盘 X。若预算为 3，一轮可报告两条 `checkpoint` 和一条 `snapshot`。前台操作不受后台批次限制。

### 5.4 启动恢复与离线校验

[启动恢复](../../internal/sandbox/reconcile_startup.go)在接纳请求前单趟收敛，此时没有上次进程的 Pin。将未完成的 `capturing` 和四类持久引用均为空的 `ready` 产物同步标为 `deleting`，避免崩溃中断的 Fork 持续占用配额。启动阶段只更新状态，保留所有 `deleting` 记录供后台 GC 幂等重试清盘。`quarantineBrokenSandboxes` 对暂停行检查休眠 ID 非空、目标存在、同租户且为 `ready`，否则隔离并保留现场。损坏的租户状态不得退回镜像启动。

离线 `VerifyReadySnapshots` 在同一数据库视图中按持久引用分类。任一持久引用存在时，强制校验 manifest 摘要、身份、镜像与规格、文件清单完整性（`CompleteCaptureFiles`）、各文件 SHA-256 和 COW 拓扑。空或残缺的 `Files` 一律失败。无引用的 `ready` 残留跳过内容校验。`VerifyReadySnapshots` 分别返回已验证产物数和无引用残留数，由 [`InspectStateReport`](../../internal/application/ops.go) 传递给 [doctor](../../cmd/silo/doctor_linux.go) 分项展示，残留不计入已验证数。仅[运行中 Fork 的临时捕获](../../internal/sandbox/fork.go)允许省略内容哈希，此类产物禁止建立持久引用。

## 6. 开发基线与取舍

保留单表并增加 `sleep`、`fork` 类型会遇到同一份状态同时承担休眠和检查点用途的问题。继续使用 `published` 则无法表达独立 TTL。拆表增加了查询和迁移成本，换来明确的资源身份与可验证的回收条件。当前只需要四类持久引用，暂不引入通用引用表、模板版本、标签或跨节点复制。

**统一的物理格式**　BootCache、Template、Checkpoint 和暂停中的 Sandbox 都可持久引用 Snapshot。运行中 Fork 临时捕获一次并持有 Pin，暂停中 Fork 复用休眠引用。所有捕获均使用 `snapshots/snap-*`。manifest 不含业务 `kind`，必填 `tenant_id`，系统产物显式写入空字符串。授权和计费以 `snapshots.tenant_id` 为准，离线校验与恢复前均须核对 manifest 中的值。`tenant_id` 缺失、归属不符或 manifest 结构无效时校验失败并禁止恢复。

**数据库基线**　新表和索引直接维护在 [000000_baseline.up.sql](../../internal/migration/000000_baseline.up.sql)，`user_version` 保持 0。旧开发库不提供原地迁移。

## 7. 验收

以组件场景验证资源关系，以真实 VM 验证恢复和文件生命周期。

| 场景 | 可观察结果 |
|---|---|
| 同次 Pause 下分别创建 A、B，重放 A 的幂等键 | 只有一次 Capture、无额外 VM 启动、两个 ID、一个 Snapshot。重放返回 A |
| 删除 A 后再创建 C | A 持续返回 404，B 的到期时间不变，C 使用新 ID |
| 所有 Checkpoint 删除后 Resume，以及先 Release 再 Claim 保留的 Checkpoint | 两种顺序均能恢复原状态，最后一个引用释放后才允许回收 |
| Running Fork、Paused Fork、分支失败 | 新增捕获次数分别为一次、零次。无用户 Checkpoint，失败后无遗留 Pin |
| Clone 与删除、到期、GC 并发 | 已接纳的读取完成，新访问被拒绝，重复 GC 安全 |
| 共享引用与租户隔离 | 底层存储只计一次，跨租户及跨类型 ID 不可见，系统缓存不占租户额度 |
| 暖池领空、缓存失效、模板过期 | Image 按阶梯选择路径，模板和检查点不退回冷启，旧 Warm VM 不再可领 |
| 满租户配额，分别删除最后一个模板或检查点、Resume、Release、隔离清理 | 包含同一产物上已过期但未清理的引用。无 Pin 时提交后立即可复用额度，即使删盘失败也成立 |
| WAL 下暂停删除事务于标记后、提交前，并并发预留 | Claim、Fork、Resume 和补池均不得基于旧视图接纳。交换顺序则已预留读取可完成 |
| GET/List 并发删除，重启后查询 Fork 分支 | 目录查询无需读文件，无删盘导致的 500。分支仍返回 `fork` |
| 缓存兼容性变化或磁盘 manifest 损坏，维护器并发替换 | 旧 Warm VM 不再可领，旧检查结果不误删新映射，重建失败仍可冷启 |
| 两条过期引用共享一个产物，分别用 Batch 1 和 3 | 按 §5.3 核对 dry-run 候选、实际报告和计费时点，dry-run 不改变状态 |
| manifest 归属不符，持久产物缺少 `Files`，临时 Fork 在 `ready` 后崩溃 | 归属错配被拒，持久产物校验失败，无引用 Fork 残留启动时解除计费，外键检查通过 |
| 在封存后、引用提交后、删除标记后分别重启 | 无悬空业务记录，无误删有效产物，孤立产物最终回收 |

实现阶段运行 `just check-sql`、`just test`、`just test-race`、`just lint`，并在支持 KVM 和 COW 的宿主运行现有运行时 E2E。重点扩展 `test/component/sandbox_lifecycle_test.go`、`snapshot_ttl_test.go` 和 `warm_pool_test.go`。
