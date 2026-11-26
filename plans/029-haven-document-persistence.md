# 029：Haven 持久层文档化重设计

## 状态与范围

**IMPLEMENTED（普通验证绿，原生验收缺项不变）**。范围：`haven/store/migrations/000000_baseline.up.sql` 的 schema 重设计，`haven` 下 operation、machine、sandbox、image、quota、supply、gc、authorization、store 各包的持久化实现与查询，以及相关文档（store README、docs/durable-workflows.md、docs/engine-integration.md 等）。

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

## 结果（73 表/844 行 → 30 表/383 行；命名查询 364 → 276）

落地的划分规则：**列只为真实 SQL 筛选/聚合或 CAS 守卫存在；不可变意图、聚合进度与发布快照是文档 blob**。当前态目录行（sandboxes、vms、snapshots、checkpoint_bindings、pool_slots、quota 系列）保持列式——它们的每一列都在守卫条件里。工作流状态全部进入 `operation_steps.progress` 或所属文档列：

- `operations`：`request`（冻结意图）、`result`（终态）、`publication`（冻结交付视图+响应摘要）、`request_mac`（单次写入）。吸收原请求明细、命令明细、结果列表、published_* 共 14 表。
- `operation_steps.progress`：resource/capture/fork/gc/image_import/warm_claim 的进度文档，吸收 15 张 progress 及卫星表。每类转移收敛为单条带 `input_hash`+前态守卫的 CAS。
- `sandbox_settings.settings`：env/规则/secrets 从 4 表并为一份文档。
- `image_manifests.manifest`（内容寻址）+ `image_caches.witness`：吸收 layers/tools/files/artifacts/witnesses 6 表。
- `templates`（owner+候选+当前版本一行）+ `template_versions.record`：吸收 labels/owners 拆分。
- `snapshots`：吸收 snapshot_owners/snapshot_publications（`source_kind`、`record_hash` 列）。
- `deletion_claims`：删除回执（含文件树）+ 当前路径回收权合一，退休行即历史。

有意保留的 Slim 表：`instances`/`resource_versions`（代际 witness 日志）、`vm_memory_backings`/`network_policies`（真实唯一性闸门）、`snapshot_source_leases`（避免 holder 编码耦合）、`quota_refs`+`resource_refs`（已是通用机制）、`cleanup_intents`（通用退役状态机）、`image_intents`（digest 占用闸门）、`resource_links`（子操作反查）。

防护去向：全部写入本就是代码内 witness-guarded CAS（`RequireOne`），FK 图只是第二道网。payload 化后新增的自验：文档读回即 hash/身份断言（manifest、cache witness、settings generation、模板版本身份、warm claim 锚点），`LoadTerminalView` 对冻结交付与冻结准入做双源交叉核验。`operation_steps` 的 phase 词表 CHECK 与 `active_*` generated-column 退休闸门退役；退休顺序本就在代码同事务保证。`HasForeignKeyViolations` 保留，覆盖剩余 FK。

## 实施记录（按提交）

- B1 schema 加法 + store 文档工具（`b979796`）
- B2 operation：请求/结果/发布文档化；发布自验改为冻结视图×冻结准入双源交叉核验（`c521cd6`）
- B4a resource 步骤 progress + warm claim 锚点（`6e1dbec`）
- B4b capture/fork progress（`2604aa1`）
- B4c gc progress/outcomes（`d5f575b`）
- B6a image 目录与导入 progress；删除 23 张死表（`c6f18c2`）
- B5a sandbox settings 文档化 + blob 列按内容命名（`474731d`）
- B6b templates 注册表/版本两表化（`3a46c58`）
- B3 deletion_claims 三表合一（`29bf49b`）
- B4d snapshot owners/publications 并入 snapshots（`8978365`）
- B7 收尾：mega CHECK 退役、死列清理、文档

每批 `just generate-sql && just check-sql && go test ./...` 常绿；唯二失败为既有原生环境缺项（eUID 0 / security.capability，见计划索引）。

## 验证

每批：`just generate-sql && just check-sql && just test`（Haven 模块）。B7 额外跑 race。全程不改 `justfile` 验证入口语义；原生镜像验收缺项不受影响（仍由 025/026 遗留跟踪）。
