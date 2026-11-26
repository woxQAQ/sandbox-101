# Store lifecycle、migrations 与 sqlc

`State` 是 writer lock、共享数据库、node key 和关闭顺序的唯一所有者。普通打开、备份及恢复都使用显式 `Validation`；publication 与 workflow 两个回调缺一时，在访问 state 目录之前拒绝。业务规则由 `internal/recovery` 组合，只接收数据库和不可变的 `Origin`（目录与 review 状态），不持有运行中的总 Service 或 runtime。

已有 state 继续按 immutable probe、私有 WAL probe、业务证明核验、可写连接的顺序打开。只读阶段的回调拒绝不会触发 dispatch、补写 witness 或创建原 state 的 SQLite sidecar。publication 结构校验仍会在打开可写连接后重复执行，保留原覆盖范围；验证回调必须保持纯读取。备份读取使用已核验的 node key 检查 journal HMAC 链；review 只允许元数据诊断，不授权新效果。`haven/internal/application/store.go` 仅为普通与离线入口组装同一验证器；App 直接持有 State，没有第二层 store adapter、key、锁或数据库。

`State.Handle()` 向业务服务借出 `TransactionalDB`（查询与 `BeginTx`）、目录和恢复模式。业务写入在 SQLite 事务提交时完成。`State` 负责关闭数据库、保管 node key 和释放 writer lock。

发布前 schema 版本固定为 **0**。表、约束和索引直接维护在 `migrations/000000_baseline.up.sql`，运行时通过 embed 读取，sqlc 读取同一份 SQL。`operations` 每行保存创建时间，提交终态时在同一条更新中写入完成时间。

`Migrate` 在 writer lock 下检查 SQLite `application_id`、`user_version` 和库内对象。新 SQLite 文件的 `user_version` 默认为 0，只有 application ID 为 0 且没有用户对象的库才进入初始化。schema、Haven application ID、node key 指纹以及 Goose 的零号记录在同一事务提交；初始化失败时一起回滚。成功后 State 执行 SQLite WAL checkpoint，再写入 `node.key`。

已有 state 在只读 probe 中核对 Goose 版本记录、node key 指纹、DB application ID 和 schema 版本、publication 和 workflow proof。普通启动拒绝旧原型及不完整格式，保留现场供人工恢复。

`HasForeignKeyViolations` 为启动结构验证和 GC 的只读事务提供 normalized reference 检查；PRAGMA 由 store 持有，query/row/close 失败保留未知，不解释为不存在引用。

journal 与 `node_key_fingerprint` 的读写由本包 `internal/dbgen` 生成。`AppendAudit` 在调用者业务接纳保护内执行事务，核验追加恰好一行后提交。

手写维护 SQL 限于以下操作；新增操作需要审阅其事务、归属和恢复语义：

| 位置 | 允许的维护操作 |
|---|---|
| `state_linux.go:initialize` | 写入 node key 指纹、`wal_checkpoint(FULL)` |
| `state_linux.go:validate` | quick_check、application_id/user_version、`sqlite_master` 的 trigger 检查 |
| `migrations.go:Migrate` | SQLite header、空库检查、嵌入的 v0 baseline 和 Goose 零号记录 |
| `validation.go:HasForeignKeyViolations` | foreign_key_check |
| `backup_linux.go:backup` | VACUUM INTO |
| `statements.go` | 原 bounded statement cache 的 PrepareContext/QueryContext/QueryRowContext 委托 |

其余静态 SQL 必须经所属包的 queries.sql/dbgen；用例、controllers 和能力非生成代码不能通过 raw Query/Exec/Scan 绕过私有 sqlc。

领域 SQL 由 `haven/sqlc.yaml` 生成到所属包的 `internal/dbgen/`。相同业务键和归属条件下，多个调用方可以从同一份查询结果读取所需字段。按 tenant 查询、按 witness 比对、核验影响行数等契约分别保留。生成结构留在领域内，事务内操作绑定原 `*sql.Tx`。

打开数据库时计算 `node.key` 的 SHA-256，与建库时记录的指纹核对。离线备份清单的 `format` 为 3，分别记录 `haven.db` 和 `node.key` 的校验和。VM、checkpoint、配额、镜像缓存和其他可退休记录以 `deleted_at` 保存 UTC 删除时间。接纳、恢复、GC 和计费只读取 `deleted_at IS NULL` 的行。退休更新同时匹配活动行与原归属条件，成功后历史行保留原业务键和内容。可重用的键只约束活动记录。备份包含这些历史行。

持久化分两类形状。**当前态目录行**（sandboxes、vms、snapshots、checkpoints、pool_slots、quota 等）保留为列：这些列是真实的筛选条件或 CAS 守卫，每次转移由带全部见证字段的守卫写入 + `RequireOne` 保护。**工作流状态与聚合**（请求、结果、发布、步骤进度、manifest、cache witness、settings、模板版本）是不可变意图或整体替换的文档，存为 blob 列，读回时按内容 hash 或身份断言重验。列只为真实 SQL 筛选或守卫存在；文档内不复制列字段。

`templates` 一行登记 owner、候选与当前发布版本；版本内容在 `template_versions.record`。`pool_slots` 的 ready 索引服务于选择。重启时从这些记录与 `activation:warm` 的步骤重建 claim，再核对接纳时的摘要。模板替换、slot 退休和当前 VM 归属转移都遵循这条历史链。

`operation_steps` 保存步骤身份、候选资源、期望实例、状态、阶段和 `progress` 负载文档；`input` 保留需要按字节核验的冻结输入。各工作流（resource、capture、fork、镜像导入、GC、warm claim 等）的 progress 结构是该步骤 payload 的私有 schema，读写共享 SQLite 事务。

`operations` 固定作用域、幂等键、动作与请求种类，意图整体冻结在 `request`，终态结果在 `result`，发布快照在 `publication`（含响应摘要，重放时与冻结准入交叉核验），`request_mac` 单次写入后不可变。同键重试解码原请求逐字段比较。

`deletion_claims` 合并删除回执与当前路径回收权：退休行即历史证明。`cleanup_intents` 与 `resource_refs` 是跨资源的通用责任登记。journal 与认证存储不变。

`tenants.max_sandboxes` 和 `tenants.max_storage_mib` 是非负整数列。`authorization.Repository` 在同一条 UPSERT 中写入 token hash 和两项预算。认证 sandbox token 时只查询 `sandboxes.tenant` 和 `sandboxes.id`，普通认证按 `state` 排除已终止记录。

`operation.Repository.LiveTenantRequestAndResult` 在同一快照读取资源参数和结果，核对租户作用域及运行状态。provisioning 从原 cold、clone 或 restore 请求取得模板、快照、预期实例及 stop operation，与资源步骤及历史归属共同核验。

```nu
just generate-sql
just check-sql
```

工具版本固定在 `tools/go.mod`，生成绑定提交到版本控制，普通构建不需要 sqlc。`check-sql` 在私有临时目录重新生成并逐文件比较，能检测缺失、多余和修改的生成文件，拒绝领域查询中的物理删除、命名/位置参数混用及生成后残留的 sqlc 参数宏，不改写工作树。`just fmt` 的 structfmt 阶段排除 sqlc 输出。
