# Haven 目标表用途与参考实现对照

表中列出前一版 Haven 方案的 24 张目标表，以及另计的 `goose_db_version`（历史设计对照；当前控制面已简化为 7 张资源表并用 `PRAGMA user_version` 管理）。表名和用途描述的是当时设计目标。参考列按实际职责对照，覆盖 SQL、Redis、持久文件和运行期锁。「未核实到」限于所列检出版本。外部计费服务和未检出的实现不在范围内。 [Haven 当前 baseline](../../internal/store/migrations/000000_baseline.up.sql)

参考版本为 Cocoonstack 的 Cocoon `b3b40f3b` 与 sandbox `421e4756`、CubeSandbox `5741deb4`、E2B `4ecf3643`、Microsandbox `0feec232`。

| Haven 目标表 | 用途 | Cocoonstack | CubeSandbox | E2B | Microsandbox |
|---|---|---|---|---|---|
| `node_key_fingerprint` | 保存建库时的节点密钥指纹。打开数据库或恢复备份时确认 `node.key` 与该库配对。 | 校验 SQLite 应用标识和版本，未见节点密钥绑定。 | 保存迁移 SQL 指纹，未见节点密钥绑定。 | 使用配置提供的 `NODE_ID`，未见数据库绑定。 | 控制会话复核 SQLite 文件身份，可检测文件被替换。 |
| `journal` | 保存仅追加的签名审计记录，供备份与诊断核验审计链。 | 可轮转的 JSONL 审计日志，写入路径无事件签名。 | CubeOps 将操作者和动作写入库，未见签名链。 | Sandbox 生命周期事件写入 ClickHouse，未见签名链。 | 有执行日志，未核实到签名控制面审计。 |
| `operations` | 保存对外操作的请求、认证作用域、幂等键和终态结果。同键重试核对原请求并返回已提交的结果。 | 启停重试按 VM 当前状态处理。 | 模板 `COMMIT` 按请求 ID 重用持久 job，拒绝同键异参，覆盖特定入口。 | 创建 API 在 Redis 保存请求指纹和首次记录的响应。重放有 TTL，响应在业务执行后单独写入。 | 控制请求可在进程内重放，托管 job 另有落盘状态。未核实到跨重启重放原始冻结结果。 |
| `operation_steps` | 保存每个可恢复步骤的冻结输入、状态、进度和原始 witness。重启从这里决定续跑步骤，父子操作关联也存于对应 step。 | 休眠前写入 claim 的 `PendingSnap`，重启接续该流程。 | 镜像 job 持久化 phase 和结果，可接续构建分发。 | River 持久化任务，失败时重跑任务。`JobSteps` 包装执行和遥测，未持久保存逐步游标。 | 快照迁移持久记录阶段与文件身份，范围限于该流程。 |
| `cleanup_intents` | 记录哪个 step 承担资源清理，以及责任待处理、已移交还是已完成。原 operation 终结后，清理仍可独立恢复。 | VM 删除前提交 tombstone，清理失败后可恢复。 | Snapshot tombstone 在释放引用时保存待清理 artifact IDs。 | 项目删除和团队资源清理任务同事务入库，按整个团队登记责任。 | 镜像清理先记录意图，快照删除先写隔离记录，两条路径都可恢复。 |
| `deletion_receipts` | 保存删除前冻结的路径、文件树和 inode 身份。进行中的删除独占路径，崩溃后凭同一回执续跑，完成后保留回执供核验。 | Tombstone 冻结路径，在资源排他 lease 下删除，未固定目标 inode。 | 网络状态删除核对路径和内容 SHA-256，未见持久原 inode 回执。 | 对象 tombstone 用于逻辑删除和阻止读取，未见原 inode 回执。 | 镜像缓存清理记录原路径并保留硬链接，恢复时只删仍指向同一文件的条目。范围限于参与协议的缓存文件。 |
| `tenants` | 保存租户身份、凭据哈希、Sandbox 数量上限和存储额度上限。 | 保存 token 哈希和 `max_claims`，各节点执行上限。 | 外部鉴权回调或部署级 API key，未见本地租户配额表。 | `teams`、凭据和 `team_limits` 分开存，通过团队关联。 | Cloud SDK 发送出站 API key，未核实到服务端租户目录。 |
| `sandboxes` | 保存 Sandbox 归属、生命周期、当前 VM 或休眠快照、配置 fence，以及可查询的 `terminated` 终态。 | `claims.json` 持久保存 Sandbox、租户、VM 和休眠归属。 | Master 用 Redis 保存生命周期，Cubelet 另有节点记录。 | 运行态在 Redis，暂停后通过 PostgreSQL 快照恢复，沿用 Sandbox ID。 | SQLite `sandbox` 记录稳定身份、状态和配置。 |
| `sandbox_settings` | 保存生效配置和 generation，包括生命周期设置、环境配置、出网策略和所需 secret 的声明。配置更新和数据面接纳用 generation 核对版本。 | Env 随 claim 持久化，更新时核对 claim 和转换锁。 | `SandboxSpec` 保存创建请求，在线网络更新后尽力回写供恢复使用。 | 当前配置内嵌于带 `ExecutionID` 的 Sandbox 记录，暂停时写入快照。 | 同一 Sandbox 行内有 `config` 和 `active_config`，在线写入匹配旧配置、run ID 和 PID。 |
| `checkpoint_bindings` | 保存公开 checkpoint ID 与源 Sandbox、租户和底层 snapshot 的绑定。删除一个 checkpoint 时释放其绑定。 | Checkpoint ID 同时定位公开元数据和可恢复 export。 | 主 API 直接暴露 snapshot ID，内部暂停表保存 Sandbox 到快照的绑定。 | 公开 ID 或 tag 经 snapshot template 关联底层 build，tag 可以移到更新的 ready build。 | 对外使用 snapshot ID，索引同行记录内部 checkpoint manifest。 |
| `vms` | 保存逻辑 VM 的当前状态、宿主 slot、当前实例和负责它的 operation。启停、接管和回收用它核对当前归属。 | 引擎有独立持久 `VMRecord`，Sandbox claim 指向当前 VM。 | 当前归属由 Sandbox 路由和节点 containerd task 表达。 | Orchestrator 的内存 `live` map 按 Sandbox ID 定位当前实例。 | 由 Sandbox 与当前 `Running` run 联合确认 VM 归属。 |
| `vm_generations` | 保存逻辑 VM 下仍需核验或回收的每一代实例及观测和磁盘 witness。恢复产生新一代后，旧代仍可独立枚举和回收。 | 当前 VM 持久记录 `TransitionGeneration`，它按状态转换递增。 | 当前 shim 持久保存 PID 和进程启动时间，rollback generation 用于派生 rootfs。 | 同一 `ExecutionID` 下可换新 `LifecycleID`，内存 map 保留旧实例直至清理。 | `run` 逐次持久保存 PID、状态和退出信息，未核实到逐代冻结的磁盘 witness。 |
| `network_policies` | 保存当前策略所绑定的 VM 实例、安装 operation 和策略摘要。替换或清理时匹配原绑定，保护后继实例。 | 持久保存每个 NIC 的网络状态和 CNI 清理参数。 | 按 TAP 持久保存策略和删除状态，清理时核对 `ifindex` 是否复用。 | 先写 Redis 运行配置，再发节点 RPC 应用。回收网络槽时重置策略。 | VM 启动时装入运行期网络策略，另持久保存地址槽。 |
| `snapshots` | 保存当前 snapshot 目录记录，包括来源 capture、租户、发布状态和删除状态。快照选择与新 lease 接纳从这里检查可用性。 | 本地目录先记 `pending`，同步产物后发布。 | Master 有 SQL 发布目录，Cubelet 保存物理产物位置。 | PostgreSQL 目录关联快照与 build，恢复选 ready build。 | `snapshot_index` 记录发布阶段，恢复时复核描述符摘要。 |
| `snapshot_source_leases` | 保存哪个在途 step 正在读取哪个源 snapshot。每步最多持有一个源，结束后释放或同事务交给长期 backing。 | 用共享 `flock` 防止读时删除，随句柄关闭释放。 | S3lvol 使用 export pin 和远端对象续租，覆盖存储层读取窗口。 | Peer 读取时持有进程内缓存 pin，读完释放。 | 恢复复制 worker 持有共享 lease，删除须取得排他许可。 |
| `vm_memory_backings` | 保存某一代 VM 仍持有的 RAM backing、源 snapshot 和文件证明。源快照目录硬删后仍可找到依赖。 | 用 run dir 硬链接和私有 mmap 保有 backing，未见独立归属账本。 | `SnapshotRuntimeActive` 持久保存来源快照、Sandbox generation 和内存卷。物理删除等待活动引用释放。 | VM 在整个运行期持有模板 pin，关闭后释放。持有关系在节点进程内。 | VMM 持有 `.ram` 文件或内存 FD 的 pin，清扫需要排他锁。 |
| `templates` | 保存模板名的持久归属、候选构建和当前发布指针。滚动构建期间，已有发布版本继续服务。 | 发布元数据同时保存 owner 和当前 export generation。 | 有持久模板定义和可转移的全局别名。 | `envs.team_id` 保存归属，通过 tag 选择最新 ready build。 | Snapshot group 有持久 `head`，未见相应的租户模板归属。 |
| `template_versions` | 保存每次发布的冻结模板配置和 golden snapshot。已接纳的 claim 或 pool slot 可按固定版本恢复。 | 发布生成独立 export 和 digest，常规读取按模板 ID 选当前代。 | 定义行带版本和请求，部分字段可原地更新。 | `env_builds` 的 build UUID 定位具体版本，assignment 关联模板与 tag。 | Group 成员按快照 ID 固定描述符，版本化对象是快照。 |
| `pool_slots` | 保存 warm pool 成员的补充、就绪、选中和清理状态，用于并发选择、原子认领和回收。 | 有 warm VM 池和 claim 交接。未领取成员在内存，领取后持久化 claim。 | 有预制磁盘和 TAP 池，未核实到 warm VM 成员表。 | 有预建和复用的网络槽，未核实到 warm VM 成员表。 | 未核实到预热 VM 池及其认领机制。 |
| `images` | 按 OCI digest 保存不可变镜像发布、物化 manifest 和校验摘要。VM 启动与恢复读取固定的产物描述。 | 索引按 ref 保存 manifest digest 和各层。 | `RootfsArtifact` 保存源 digest、ext4 校验值和产物位置。 | OCI 是构建输入，发布的可复用产物按模板 build ID 定位。 | Manifest 按 digest 保存，独立的 `image_ref` 允许 tag 移动。 |
| `image_import_claims` | 保存当前独占某个 OCI digest 的导入操作。失败产物仍需清理时保留占用，避免新导入接手同一目标。 | 用 digest 文件锁协调 blob 安装和索引提交，失败残留由 GC 回收。 | 按构建规格指纹串行化，同指纹的 `CLEANUP_PENDING` 阻塞后继注册。 | 有活跃模板构建占位，失败终态解除占位。 | Pull 和层物化有文件锁，未见失败后继续占用的持久认领。 |
| `image_caches` | 按 builder 和 layer digest 保存可复用层、文件证明和原始操作，供导入复用与 GC 核验回收。 | 按 layer digest 复用 EROFS 层和启动文件。 | 本地压缩层 blob 按 digest 复用并按容量淘汰。 | 对象存储按 scope 和 recipe hash 索引可复用构建层。 | EROFS layer 按 `diff_id` 复用，fsmeta 按 manifest digest 缓存。 |
| `quota_allocations` | 保存每笔尚未释放的租户 slot、每代 VM 磁盘、snapshot 或预留存储额度。按租户聚合，同一租户的同一个 snapshot 只占一笔。 | 按 live claims 做租户准入，另按 snapshot ID 发存储计量事件。 | 节点汇总用量，快照活动引用阻止回收，未见租户资源台账。 | Redis 原子统计团队现有 Sandbox 和待启动占位，范围是并发准入。 | 有单卷配额，另有按文件身份给硬链接去重的本地用量扫描。 |
| `host_capacity_reservations`（已删除） | 过去保存工作流和资源预留的宿主磁盘字节、内存和 vCPU。当前节点准入直接从活跃 `vms`、`snapshots`、`images`、`image_caches` 求和，不再有预留表。 [配额与容量](../sandbox-architecture.md#配额与容量) | 启动前保存 CPU placement，协调并发启动。 | 根据节点剩余容量筛选，部分恢复路径做尽力检查。 | Pause 磁盘预留在进程内扣减和释放。 | CPU 和 NUMA 内存按 run 持久分配，写回缓冲另有宿主级 allocation。 |
| `goose_db_version`（前一版方案另计；当前已改为 `PRAGMA user_version`） | 前一版由 Goose 管理数据库初始化与 schema 版本；当前实现见 [Haven 初始化](../../internal/store/migrations.go)。 | SQLite 初始化和打开时使用 `PRAGMA user_version`。 | 使用 Goose。 | PostgreSQL 迁移使用 Goose。 | 使用 SeaORM migrator。 |

这次对照最直接的表设计启发是重新评估 `sandbox_settings` 的拆分。Cocoon、E2B 和 Microsandbox 都把配置嵌入 Sandbox 记录，Microsandbox 还按运行实例核对生效配置的更新。`snapshot_source_leases` 与 `vm_memory_backings` 则分别覆盖在途读取与 VM 运行期，两个时段各有对应的机制。对于两张通用 `refs` 的去重，CubeSandbox 在同一事务里从模板、构建和快照记录查询共享产物的实际持有人。
