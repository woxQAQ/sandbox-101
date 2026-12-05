# Store lifecycle、migrations 与 sqlc

`State` 是 writer lock、共享数据库和关闭顺序的唯一所有者。节点私有凭据（sandbox token 与 egress secret 版本）由 `store.CredentialStore` 保存在 state 目录的 `credentials/` 子目录。普通打开、备份及恢复都使用显式 `Validation`；publication 与 workflow 两个回调缺一时，在访问 state 目录之前拒绝。业务证明规则由 `internal/application.StoreValidation()` 经统一 step registry 提供，只接收数据库和不可变的 `Origin`（目录与 review 状态），不持有运行中的 `App` 或 runtime。

已有 state 继续按 immutable probe、私有 WAL probe、业务证明核验、可写连接的顺序打开。只读阶段的回调拒绝不会触发 dispatch、补写 witness 或创建原 state 的 SQLite sidecar。publication 结构校验仍会在打开可写连接后重复执行，保留原覆盖范围；验证回调必须保持纯读取。备份只包含 `haven.db` 与可重新交付的 `credentials/sandboxes/` token 文件（按数据库中的身份与摘要核验），显式排除节点私有 `credentials/secrets/`；review 只允许元数据诊断，不授权新效果。`internal/application/store.go` 为普通与离线入口组装同一验证器；App 直接持有 State，没有第二层 store adapter、key、锁或数据库。

`State.Handle()` 向业务服务借出 `*store.Database`（内部封装写事务序列化锁 `WriteTx`/`WriteTxIf`/`WithWriteTx`/`WithReadTx`）、目录、恢复模式和凭据存储。业务写入在 SQLite 写事务提交时完成，外部包不直接访问裸互斥锁。`State` 负责关闭数据库和释放 writer lock。

发布前 `user_version` 固定为 **0**。预热成员共享查询视图 `unclaimed_warm_members`。表、视图、约束和索引直接维护在 `migrations/000000_baseline.up.sql`，运行时通过 embed 读取，sqlc 读取同一份 SQL。`operations` 每行保存创建时间，提交终态时在同一条更新中写入完成时间。

`Migrate` 在 writer lock 下检查 SQLite `application_id`、`user_version` 和库内对象。只有 `application_id` 和 `user_version` 都为零且没有用户对象的数据库可以初始化。schema、Haven application ID、user_version 和 Goose 的零号记录在同一事务提交；初始化失败时一起回滚。成功后 State 执行 SQLite WAL checkpoint。

已有 state 在只读 probe 中核对 Goose 版本记录、DB application ID 和 schema 版本、publication 和 workflow proof。只读 probe 将业务表、Goose 表、视图、索引及其他用户对象的 SQLite DDL 与新库逐项比对，并要求迁移历史恰好包含一条已应用的零号记录。同为 v0 的开发库也必须匹配当前布局，否则保留现场供人工恢复。

`HasForeignKeyViolations` 为启动结构验证和 GC 的只读事务提供 normalized reference 检查；PRAGMA 由 store 持有，query/row/close 失败保留未知，不解释为不存在引用。

出网审计由 `internal/dataplane.AuditLog` 持有（节点私有同步 JSONL writer）：Haven 进程用自己的锁串行追加和轮转，`inject` 在凭据头变更前完成追加与文件同步，失败时数据面返回现有 503。journal 表与本地 HMAC 链已删除；审计不进入控制面备份，另行按部署保留。

手写维护 SQL 限于以下操作；新增操作需要审阅其事务、归属和恢复语义：

| 位置 | 允许的维护操作 |
|---|---|
| `state_linux.go:initialize` | `wal_checkpoint(FULL)` |
| `state_linux.go:validate` | quick_check、application_id/user_version |
| `migrations.go` | SQLite header、空库检查、嵌入的 v0 baseline、`sqlite_schema` 布局核验和 Goose 零号记录 |
| `validation.go:HasForeignKeyViolations` | foreign_key_check |
| `backup_linux.go:backup` | VACUUM INTO |
| `statements.go` | 原 bounded statement cache 的 PrepareContext/QueryContext/QueryRowContext 委托 |

其余静态 SQL 必须经所属包的 queries.sql/dbgen；用例、controllers 和能力非生成代码不能通过 raw Query/Exec/Scan 绕过私有 sqlc。

领域 SQL 由根目录 `sqlc.yaml` 生成到所属包的 `internal/dbgen/`。相同业务键和归属条件下，多个调用方可以从同一份查询结果读取所需字段。按 tenant 查询、按 witness 比对、核验影响行数等契约分别保留。生成结构留在领域内，事务内操作绑定原 `*sql.Tx`。

数据库无节点签名密钥：sandbox token 与 preview 凭据按对象分别取自节点私有凭据目录和进程内临时密钥。离线备份清单的 `format` 为 4，仅记录 `haven.db` 与可重新交付的 `credentials/sandboxes/` token 文件校验和（显式排除 `credentials/secrets/`）；备份前按数据库中的身份与摘要核验每个 token 文件，恢复时复核同一对记录。VM、checkpoint、配额、镜像缓存和其他可退休记录退休即物理删除：`DELETE` 同时匹配原业务键与原归属条件，`RequireOne` 验证影响一行。退休后仍需核验的历史证明由 operation 终态、冻结 step 输入与 `deletion_claims` 回执承担，不保留退休资源行。

持久化分两类形状。**当前态目录行**（sandboxes、vms、snapshots、quota 等）保留为列：这些列是真实的筛选条件或 CAS 守卫，每次转移由带全部见证字段的守卫写入 + `RequireOne` 保护。**工作流状态与聚合**（请求、结果、发布、步骤进度、manifest、cache witness、settings、供给 spec）是不可变意图或整体替换的文档，存为 blob 列，读回时按内容 hash 或身份断言重验。列只为真实 SQL 筛选或守卫存在；文档内不复制列字段。

预热成员没有独立表：refill step 固定 `(tenant_id, snapshot_id)` 键与预算，`link:clone` 子步骤固定 VM 与实例。未领取归属由业务行推导：refill step 已完成、clone link 已成功、对应 pool sandbox 仍为 `provisioning`，且没有锚定该 refill 的 `warm_claim` step（`source_operation_id`）或已接纳的 `supply_cleanup`。进程内队列只做索引；领取在同一事务中核验，交接本身是 claim anchor 与 slot 赋值。重启时已知未领取成员走可信清理，已接纳的 claim 从其冻结步骤接续，未知成员保留预算。

`operation_steps` 保存步骤身份、候选资源、期望实例、状态、阶段和 `progress` 负载文档；清理责任也随所属 step 保存为 `cleanup_id`/`cleanup_resource_kind`/`cleanup_resource_id`/`cleanup_status`/`cleanup_witness_hash`，由唯一索引保证同一资源只有一个活动 collector；`input` 保留需要按字节核验的冻结输入。各工作流（resource、capture、fork、镜像导入、GC、warm claim 等）的 progress 结构是该步骤 payload 的私有 schema，读写共享 SQLite 事务。

`operations` 固定作用域、幂等键、动作、调用者角色与请求种类，意图整体冻结在 `request`，终态结果在 `result`，发布快照在 `publication`（含响应摘要，重放时与冻结准入交叉核验）。同键重试解码原请求逐字段比较，并核对冻结的 `caller_role`；含真值请求的 MAC 已删除，秘密真值经凭据版本引用进入。

`deletion_claims` 合并删除回执与当前路径回收权：退休行即历史证明。清理责任跟随所属 step。阶段 030-4b 删除通用 `resource_refs`，阶段 030-4c 删除通用 quota 依赖表 `quota_refs`，阶段 030-5 删除宿主预留表 `host_capacity_reservations`：holder 与 GC root 全部由 `vms`、`vm_generations`、`snapshots`、`snapshot_source_leases`、`sandboxes`、`images`、`image_caches`、`operation_steps`（含 4a `cleanup_*` 列）、`deletion_claims`、冻结 step 输入与 child link 推导；身份集合未知时保留并延期，不当作不存在。费用 holder 按费用类别从具体业务行推导（slot 取 sandbox 状态与 cleanups，`vm_disk` 取原 resource step 的 VM 归属，`snapshot` 取 publication/backing/lease/sleep，`pending_storage` 取冻结该预算的 step 及其后继 cleanup），分别由 `internal/machine/custody.go` 与 `internal/sandbox/custody.go` 枚举；`quota_resources` 归属 `internal/tenant`。宿主预算同样不再是独立表：`vms`、`operation_steps`、`snapshots`、`images`、`image_caches` 各自保存自己仍欠的冻结上界（`host_bytes`/`host_memory_mib`/`host_vcpus`），接纳事务经 `internal/store/host_budget.go` 在写事务内求和。

阶段 030-2 的合并布局：`sandboxes` 行内保存配置文档（`settings`/`settings_generation`）、当前 fence（`fence_operation_id`）和 token 摘要；link 子操作身份并入 `operation_steps` 的 `child_operation_id`/`child_kind`（`resource_link` 行），child→parent 反查走同表部分索引；`vm_generations` 每个原资源 step 一行，固定实例、出生观测、磁盘证明、可选 memory-ranges backing 与 `source_snapshot_id` 反查；`vms` 行内保存当前网络安装（安装时实例、operation、策略摘要）；`images` 以 digest 单行表达导入占用、失败待清理与已发布（manifest 同行存储），占用行由可信清理按业务键硬删。阶段 030-4a 删除 `cleanup_intents`：清理 id、资源身份、状态与 witness 并入所属 `operation_steps` 行。阶段 030-3c 删除 `pool_slots`：预热键由 refill step 的 `candidate_resource_id` 固定，未领取归属由 refill step、clone link、pool sandbox 状态与缺失的 `warm_claim` anchor 共同推导，可领取队列只在进程内。阶段 030-3b 删除 `templates`/`template_versions`：冷启动、构建和领取直接使用 image digest、shape 与已发布 snapshot。阶段 030-3a 删除 `checkpoint_bindings`：`snapshots` 证件行同时保存捕获证明（`manifest_hash`/`record_hash`，`published=0` 时仅内部使用）与租户可引用状态（`published`），公开 checkpoint 身份就是 snapshot id，删除 checkpoint 只把该行取消发布。

`tenants.max_sandboxes` 和 `tenants.max_storage_mib` 是非负整数列。`internal/tenant.Repository` 在同一条 UPSERT 中写入 token hash 和两项预算。认证由纯叶子包 `internal/auth` 通过接口读取租户与 sandbox token 摘要，普通认证按 `state` 排除已终止记录；摘要登记在 `sandboxes.token_digest`，token 真值保存在节点私有凭据文件。

`internal/workflow.Repository.LiveTenantRequestAndResult` 在同一快照读取资源参数和结果，核对租户作用域及运行状态。provisioning 从原 cold、clone 或 restore 请求取得 image/shape、快照、预期实例及 stop operation，与资源步骤及历史归属共同核验。

```nu
just generate-sql
just check-sql
```

工具版本固定在 `tools/go.mod`，生成绑定提交到版本控制，普通构建不需要 sqlc。`check-sql` 在私有临时目录重新生成并逐文件比较，能检测缺失、多余和修改的生成文件，拒绝 REPLACE INTO、命名/位置参数混用及生成后残留的 sqlc 参数宏，不改写工作树。`DELETE FROM` 表达当前态行的可信退休（匹配原所有者、实例或摘要，验证影响一行）；`deletion_claims` 是 append-only 回执台账，行不删除，认领失效只清 `claimed` 标志。`just fmt` 的 structfmt 阶段排除 sqlc 输出。
