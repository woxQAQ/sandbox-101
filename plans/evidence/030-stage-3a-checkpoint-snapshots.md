# 030 阶段 3a：checkpoint = 已发布 snapshot — 交付记录

日期：2026-11-29。范围对应 [030 计划](../030-haven-persistence-boundaries.md) 阶段 3 的第一段（20 表 → 19 表）：公开状态放 `snapshots`、删除 `checkpoint_bindings`。3b（模板/模板版本）与 3c（池位）未开始。承接 [阶段 2 证据](030-stage-2-merged-relations.md)。

## 交付内容

- **schema（user_version 2→3）**：baseline 移除 `checkpoint_bindings`，共 19 张业务表（另计 goose_db_version）。不兼容布局按既有规则直接拒绝，保留现场供人工恢复。
- **`snapshots` 一行的两种证明**：捕获完成只写 `manifest_hash`/`record_hash`（`published=0`，内部使用），`published` 单独表达“租户可引用”。CHECK 从 `(published=1)=(manifest_hash IS NOT NULL)` 改为 `(manifest_hash IS NULL)=(record_hash='')`：证明要么同时存在，要么同时缺失。
- **checkpoint 身份 = snapshot id**：运行中 checkpoint 在捕获完成后显式 `PublishSnapshot`；暂停中的 checkpoint 只把原睡眠快照标为可引用，不唤醒也不重捕获；重复发布同一快照返回同一 id。`Result.CheckpointID`/`Result.SnapshotID` 都写该 id，publication projector 在 lifecycle step 缺失时按 snapshot id 回退（覆盖 fork）。
- **取消发布与物理删除分离**：checkpoint 删除只做 `UnpublishSnapshot`（CAS `published 1→0`）并保留原 cleanup intent；公开入口随即停止接纳新的 claim/fork/warm。物理删除仍由 `SnapshotDeletion` 按使用者、backing 与 inode 证明推进；`resource_refs`/`quota_resources` 的 holder 交接不变。
- **读取入口按问题分工**：
  - `LoadPublicSnapshot(InTx)`/`ListPublishedSnapshots`/`SnapshotPublicationByID` 供 claim、fork、warm、列表与 projector 核对公开门限。
  - `LoadSnapshotSourceForRestore(InTx)` 去掉 published 门限：恢复材料按租户 + source_kind + deleting + 原 capture 证明核验，公开门限留在入口。
  - `LoadCapturePublication(InTx)` 供 GC 与物理删除核对已定格捕获证明。
  - `LoadPublishedForDelete(InTx)`（原 `LoadForDelete`）只服务 checkpoint 删除接纳：要求仍 `published=1` 且未标删除。
  - `GetSnapshotRecordHash`、`CountSnapshotRecordProof`、`DeleteSnapshot` 不再带 `published` 条件：发布状态不属于捕获身份，接纳事务已用 `deleting=1` 冻结发布/取消发布两侧。

## 本次修复的语义缝隙

阶段 2 交接记录中的 4 条失败全部收敛在“物理删除仍按已发布证明核验”：

| 失败 | 原因 | 修复 |
|---|---|---|
| `gc TestHavenGCReclaimsInternalSleepSnapshot` | 删除工作流用 `GetPublishedSnapshotRecordHash`（`published=1`）核对记录摘要 | 改为 `GetSnapshotRecordHash`，不设公开门限 |
| `integration TestHavenRestoreSourceDeletionAfterHandoff`、`TestHavenReleasePausedAndFailedCandidates` | 同上，删除在完成阶段再次按 `published=1` 计数 | `CountSnapshotRecordProof` 去掉公开门限；`DeleteSnapshot` 按业务键匹配 |
| `integration TestHavenCheckpointDeleteRetainsForkBacking` | 取消发布后的物理删除被公开门限挡住 | 同上 |
| `integration TestHavenForkUsesCheckpointOwner` | checkpoint fork 把 snapshot id 写成分支 `template_id`，分支 birth 断言失败 | `Checkpoint` 从原 capture 的 sandbox birth 带出 `TemplateID`；fork 分支继承来源模板身份（模板拆除留给 3b） |

测试夹具随语义调整：捕获完成测试的拒绝触发器改挂 `record_hash`；checkpoint 损坏夹具改为破坏 `snapshots.directory`；恢复证明用例用“缺失捕获证明”替代原“未发布即拒绝”，并保留未发布快照可恢复的断言；身份重开用例先显式发布再核对删除证明。

## 验证

| 命令 | 结果 |
|---|---|
| `just generate-sql` + `python3 -I scripts/check-sql.py` | PASS（30 个生成文件一致） |
| `GOWORK=off go -C haven test ./... -count=1` | 除 image 两条既有原生缺项外全部通过：`merged-oci-erofs-v1` 需 effective UID 0 保 ownership，`security.capability` xattr 需特权 |
| `GOWORK=off go -C haven test -tags=integration ./integration/workflows/ -count=1` | 通过 |
| `GOWORK=off go -C haven test -race ./machine/ -count=1` | 通过（98.3s） |
| `GOWORK=off go -C haven test -race ./gc/ -count=1` | 通过（12.5s） |
| `GOWORK=off go -C haven test -race ./sandbox/ -count=1` | 通过（57.4s） |
| `GOWORK=off go -C haven test -race ./sandbox/ -run TestHavenResumeActivationHandoffRejectsSQL -count=3` | 通过（61.4s） |
| loom/sdk/types/common/tools `vet` + `test` | 通过 |

三个包并行跑 `-race` 时 `TestHavenResumeActivationHandoffRejectsSQL` 出现一次 20s 等待超时；单包 `-count=3` 通过，与阶段 2 记录的同类波动一致，按 CPU 竞争处理。

## 覆盖的阶段 3a 验收点

- 冷启动/快照创建来源：`TestHavenForkUsesCheckpointOwner`、`TestHavenForkBatchSourcesAndDelivery`。
- 暂停时发布与取消发布后仍可唤醒：`sandbox TestHavenCheckpointResponsibilityMatrix`（含 `reject_checkpoint_reference` 触发器）、`machine TestHavenSnapshotIdentitySurvivesReopen`。
- 取消发布后入口拒纳：`integration TestHavenCheckpointDeleteRetainsForkBacking`、`checkpoint_delete_test.go` 的列表与 fork 复核。
- 多 fork 共享源与切换后旧 claim：`sandbox` fork 批次、`integration TestHavenRestoreTarget*`。
- 睡眠快照回收与退额：`gc TestHavenGCReclaimsInternalSleepSnapshot`、`TestHavenRestoreSourceDeletionAfterHandoff`。

## 未运行项

- `just smoke`、完整 required-native 镜像与跨 UID、真实 VM/guest 验收：本会话未运行，沿用现行 runner 输入门禁。

## 后续

- 3b（已由 [证据 3b](030-stage-3b-direct-supply.md) 交付）：删除 `templates`/`template_versions`；claim 输入改 snapshot_id 或 image+shape；build 动作产出已发布 golden 快照；HTTP/SDK/CLI 同步。
- 3c：删除 `pool_slots`；预热队列进程内化，池成员身份落 VM 归属与费用行；重启后未领取成员走可信清理并重补池。
