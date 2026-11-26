# 029：Haven 持久层文档化重设计

## 状态与范围

**IN PROGRESS**。范围：`haven/store/migrations/000000_baseline.up.sql` 的 schema 重设计，`haven` 下 operation、machine、sandbox、image、quota、supply、gc、authorization、store 各包的持久化实现与查询，以及相关文档（store README、docs/durable-workflows.md、docs/engine-integration.md 等）。

不改业务协议、不改 Loom/guest 机制、不改 workflow 的 phase 语义与错误语义。schema 仍是未发布的 v0，直接重整 baseline，不做旧库迁移。

## 问题诊断

现 baseline（73 表 / 92 处 FK / 17 个 generated column / 32 个部分索引）是把 Go 类型图逐字段关系化的产物：几乎一个 Go 类型一张表（`command_environment`、`capture_files`、`image_layers` 即 struct 的 map/slice 字段各成一表），业务逻辑因此长在 SQL 上——~280 个命名查询、7570 行生成代码，状态机枚举在 CHECK 约束里，交接不变量在 FK 图里。

持久化被误当成关系化。本系统真正需要的只有：原子性（事务）、恢复身份（主键）、幂等核验（blob + hash）。参考实现（references/cocoonstack 的通用文档 meta 层 + 单套 tombstone 协议，microsandbox 的 blob 配置列 + 按需提取索引列）证明同等崩溃语义下 schema 可以小一个数量级。

## 审计结论（重写安全性的依据）

1. **所有写操作本来就在代码里做 witness-guarded CAS**：每个 mutation 都是 `UPDATE ... WHERE deleted_at IS NULL AND id=? AND operation_id=? AND current_instance=? ...` 配 `:execrows` + `store.RequireOne`。DDL 的 FK/CHECK 是第二道网，其唯一消费者是 `store/validation.go:HasForeignKeyViolations`（启动与 GC 的结构自检）。不变量不需要"从 DDL 搬回代码"——它们本来就在代码里。
2. **读路径几乎全是按主键取整行**：`readOperation` 用 6+ 次查询把 operation + 请求明细 + 命令 + 模板 + 规则 + 环境 + 结果列表拼回一个逻辑文档。文档化后是一次主键读。
3. **真实关系访问清单**（这些保留为列/索引，其余进 blob）：
   - `operations`：幂等唯一键 `(scope_kind,scope_id,idem_key)`；未完成 step 扫描（恢复唯一依据）。
   - `sandboxes`：认证按 `(id,tenant)`；租约扫描按 `state`。
   - `vms`：`slot` 活动唯一（并发闸门）；`(id,operation_id,current_instance,state)` 是 CAS 守卫。
   - `pool_slots`：warm 选择按 `(template_id,template_version,status='ready',created_at)`。
   - `quota_resources` / `host_capacity_reservations`：按 tenant / 全表 SUM 聚合。
   - `image_manifests`：按 `digest` 与 `manifest_hash` 双向查；`image_caches` 按 `(builder,diff_id)` 与 `witness_hash`。
   - `template_versions.snapshot_id`：快照删除闸门的反查（`CountSnapshotUsers`、`CountWarmSnapshot`）。
   - `resource_links`：按 `child_operation_id` 反查父链接（恢复路径）。
   - `cleanup_intents`：按 `(resource_kind,resource_id,status)`（退役闸门，已是通用表）。
   - `resource_refs`：按 `(resource_kind,resource_id,holder)`（已是通用表）。
   - `tenants`：`token_hash` 唯一。`journal`、`node_key_fingerprint` 不动。

## 目标 schema（73 → 19 表）

列的存在规则：**真实 SQL 筛选/聚合，或 CAS 守卫字段**。doc blob 不复制列字段，避免双真相。每张某文档表带 `rev` 整数列：读后写以 `WHERE id=? AND rev=?` 比对，等价于现在逐字段 witness 守卫（写路径本就经 storeWriteMu 串行 + 同事务读改写）。

```sql
-- 不动（4）
node_key_fingerprint, journal, tenants, resource_links(parent_operation_id,step_key,child_operation_id,child_kind)

-- 操作与步骤（2）
operations(id PK, scope_kind, scope_id, idem_key, action, request_kind, status,
           request BLOB NOT NULL,        -- 冻结意图整体（Resource/Command/Import/GC 联合）
           result BLOB,                  -- 终态 Result
           publication BLOB,             -- 发布快照+response_hash，NULL 即未发布
           created_at, finished_at, UNIQUE(scope_kind,scope_id,idem_key))
operation_steps(operation_id, step_key, action, status, phase, input_hash,
                payload BLOB,            -- 输入+各类 progress+witness+删除回执
                result_snapshot_id, receipts_hash, retired_by,  -- CAS 守卫列
                step_error, completed_at, PK(operation_id,step_key))

-- 当前态文档（6）
sandboxes(id PK, tenant, state, rev, doc BLOB, )                    -- settings/env/rules/secrets/fence 入 doc
vms(id, slot, state, current_instance, rev, doc BLOB, deleted_at)   -- instances/versions/backings/policy 入 doc
snapshots(id PK, tenant_id, published, deleting, rev, doc BLOB, deleted_at)
checkpoints(id PK, tenant, doc BLOB, deleted_at)
templates(id PK, tenant_id, published_version, rev, doc BLOB)       -- owners/labels 入 doc
template_versions(version_id PK, template_id, snapshot_id, doc BLOB)

-- 真实关系列（5）
pool_slots(...)        -- 选择列保留，去掉 FK
quota_resources(...)   -- 聚合列保留
host_capacity_reservations(...)
image_manifests(digest PK, manifest_hash UNIQUE, doc BLOB)          -- layers/tools/files/artifacts 入 doc
image_caches(builder, diff_id, witness_hash, witness BLOB, source_operation_id, deleted_at)

-- 通用责任机制（2，收敛而非新增）
cleanup_intents(id, operation_id, resource_kind, resource_id, status, step_key, witness_hash)
   -- 吸收 deletion_intents（kind='deletion'）与 image_intents（kind='image_import'）
resource_refs(resource_kind, resource_id, holder_kind, holder_id, payload BLOB, deleted_at)
   -- 吸收 quota_refs、sandbox_operation_fences、snapshot_source_leases
```

被吸收删除的表（54）：operation 请求明细 5 + command 系列 4 + result/publication 系列 5 + 各类 progress/progress 卫星 15 + sandbox 配置系列 6 + vm 卫星 4 + snapshot 系列 2 + template 系列 3 + image 系列 6 + quota_refs + deletion_history/nodes + 其余杂物。generated column 与 `active_*` 退休闸门随之消失——退休顺序本就在代码同事务内保证（先子后父），FK 只是断言。

`HasForeignKeyViolations` 随 FK 图退役；启动结构自检改为抽查关键不变量（或整个移除，由 faultPoint 测试覆盖）。

## 实施批次（绞杀者：每批 `just test` 常绿）

schema 变更先做加法（新列/新表入 baseline），逐包迁移，最后做减法（删被吸收的旧表旧列）。sqlc 保留，各包 queries.sql 随迁移重写；blob 编解码在包内 models，复用 `operation.Encode/Digest` 模式。

- **B1**：schema 加法（doc/payload/request/result/publication 列 + rev 列）+ store 文档工具。
- **B2**：operation 包（请求/结果/发布 → blob；step payload 落列）。
- **B3**：quota + gc + 责任层收敛（deletion/image intent 归并 cleanup_intents，refs 归并）。
- **B4**：machine（vms/snapshots 文档化，progress → step payload）。
- **B5**：sandbox（settings/env/rules/secrets/fence → doc；activation/warm/fork progress → payload）。
- **B6**：supply（templates/versions 文档化）+ image（manifest/cache 文档化）。
- **B7**：减法——删被吸收表与列、退役 generated column/部分索引、收缩 validation、全量 test+race+check-sql。
- **B8**：文档（store README、durable-workflows、engine-integration、architecture、AGENTS.md 如涉及）。

## 验证

每批：`just generate-sql && just check-sql && just test`（Haven 模块）。B7 额外跑 race。全程不改 `justfile` 验证入口语义；原生镜像验收缺项不受影响（仍由 025/026 遗留跟踪）。
