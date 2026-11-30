# 030 阶段 2：合并直接存储关系 — 交付记录

日期：2026-11-29。范围对应 [030 计划](../030-haven-persistence-boundaries.md) 的阶段 2（28 表 → 20 表）。承接 [阶段 1 证据](030-stage-1-audit-identity.md)。

## 交付内容

- **schema（user_version 1→2）**：baseline 移除 `sandbox_settings`、`sandbox_operation_fences`、`resource_links`、`instances`、`resource_versions`、`vm_memory_backings`、`network_policies`、`image_manifests`、`image_intents`，新增 `vm_generations`。共 20 张业务表（另计 goose_db_version）。
- **配置与 fence 并入 `sandboxes`**：行内 `settings`/`settings_generation` 文档对（CHECK 绑定）与 `fence_operation_id` 单槽位。写入全部走守卫式 UPDATE + RequireOne：initial insert 要求 `settings IS NULL`，替换按旧 generation CAS，fence 释放按持有 operation CAS。
- **link 并入 `operation_steps`**：`resource_link` 行自带 `child_operation_id`/`child_kind`（CHECK 与 action 绑定、FK 到 operations）；child→parent 反查走 `link_steps_by_child` 部分索引（GC 的 capture 反查与 `LoadChildOperation` 同源）。
- **`vm_generations`**：每个原资源 step 一行（PK = operation_id+step_key，FK 到 operation_steps），固定实例（活动唯一）、冻结 resource_hash、出生观测、磁盘证明（device/inode/mode）、可选 memory-ranges backing（活动路径唯一）与 `source_snapshot_id`。backing 安装是 `memory_path='' → 值` 的守卫写并登记源快照；退役在同一条 UPDATE 释放实例身份、磁盘与 backing。`FindRestoreStepByBacking` 改为从代际行按（快照, holder∈{vm_id, operation_id}）反查；`resource_backing_sources` 的 json_extract 索引删除。
- **网络安装并入 `vms`**：`network_instance`（安装时实例）、`network_operation_id`、`network_policy_hash`、`network_retirement_step`；核对与清除按安装时身份 CAS 清空。旧 `network_policies` 仅有的当前态查询全部等价迁移。
- **`images` 单行三态**：digest 主键；`manifest`/`manifest_hash` 同行（发布即 CAS：占用 operation+layout+input_hash → manifest，`manifest IS NULL` 保证仅从占用出发）；导入占用 = `operation_id IS NOT NULL AND manifest IS NULL`；失败待清理保留占用，可信清理按业务键硬删该行。manifest 内容寻址校验保留（读回按 hash 验证）。
- **SQL 检查限制调整**：`scripts/check-sql.py` 允许表达当前态占用回收的 `DELETE FROM`（仍拒绝 `REPLACE INTO`）；store README 同步记录该边界。

## 验证

| 命令 | 结果 |
|---|---|
| `just generate-sql` + `python3 -I scripts/check-sql.py` | PASS |
| `GOWORK=off go -C haven test ./... -count=1` | 全部通过，除 image 包既有两条原生缺项（同 029/030-1 记录，需 effective UID 0） |
| `GOWORK=off go -C haven test -race ./machine/... ./image/ ./gc/... ./supply/... -count=1` | 通过（machine race 92.8s） |
| `GOWORK=off go -C haven test -tags=integration ./integration/workflows/ -count=1` | 通过 |
| 各模块 vet、gofmt、`go -C <module> test`（loom/sdk/types/common/tools） | 通过 |

## 覆盖的阶段 2 验收点

- 原 fence 核验：`TestHavenConfigureFailureMatrix`（失败保留 fence、fence 拒写/IGNORE/提交点故障矩阵，触发器已重定向到合并后的具体写）。
- link 反查：`TestHavenForkBatchSourcesAndDelivery`、GC capture 反查（`ListCaptureLinks` 走 operation_steps 索引）、`TestHavenForkUsesCheckpointOwner`。
- 旧实例网络回调：`TestHavenDirectOldBindingCannotRevokeResumedInstance`（安装时身份核验/清除）。
- lease→backing：`TestHavenRestoreHandoffRequiresRunningStep`、`TestHavenRestoreLeaseAndIncompleteProof`（回退同时撤销 backing/lease/费用）。
- 最终 backing 枚举：`TestGCReclaimsInternalSleepSnapshot`、discard/release 的 backing 计数守卫。
- 导入失败 digest 独占：`TestHavenImageReplayDoesNotRunConflictingRequest`；失败保留占用、无发布行：`TestActualSharedOCIRejectsUnresolvedLinksAndSymlinkParents`、`TestHavenActualOCIImportRejectsReplacedOutput`。
- 目录发布：`TestHavenActualOCIImportRejectsReplacedOutput`（发布后替换拒绝）+ 发布行查询只选 `manifest IS NOT NULL`。

## 未运行项

- `just smoke`、完整原生镜像与跨 UID 验收：沿用既有 runner 输入门禁，本会话未运行。
- `TestHavenResumeActivationHandoffRejectsSQL` 在全量并发跑中出现一次超时类波动，单独复跑（含 -count=3）通过；与本次表变更无直接关联，留观察。

---

# 后续阶段

阶段 3a（checkpoint = 已发布 snapshot，20→19 表）已由 [阶段 3a 证据](030-stage-3a-checkpoint-snapshots.md) 交付；本文件只保留阶段 2 的记录。3b（模板/模板版本）与 3c（池位）未开始。
