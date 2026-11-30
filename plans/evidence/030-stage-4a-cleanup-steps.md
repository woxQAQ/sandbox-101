# 030 阶段 4a：清理责任并入所属 step

## 结果

基线从 16 表降到 15 表（`user_version` 5 → 6），删除 `cleanup_intents`。每条清理登记都依附于一个已有 `operation_steps` 行，因此清理身份、资源、状态和 witness 直接保存在该 step 上：

| 列 | 语义 |
|---|---|
| `cleanup_id` | 原 intent id；部分唯一索引取代原主键 |
| `cleanup_resource_kind` / `cleanup_resource_id` | 需要清理的资源身份 |
| `cleanup_status` | `armed`/`blocked`/`pending`/`retained`/`transferred`/`done` |
| `cleanup_witness_hash` | 原 intent witness，继续与冻结输入比对 |

`active_image_collector` 与 `active_supply_collector` 两个部分唯一索引改挂在 `operation_steps` 上，`cleanup_steps_by_resource` 服务按资源/状态的枚举。

## 行为变化

- `InsertCleanupIntent`、`InsertBlockedCleanup`、`InsertArmedCleanup` 由 INSERT 改为对所属 step 的条件 UPDATE（要求 `cleanup_id=''`），重复登记或错误的 step 身份仍由 `RequireOne` 拒绝。
- 查询 `GetPendingCleanupBody`、`CleanupBody`、`MatchingCleanupCount`、`CountUnfinishedCleanupResource`、`PendingCleanupResourceOwner`、`ListPendingCleanupOperations`、`GetCleanupKindStatus` 等全部改读 `operation_steps` 的 cleanup 列。
- 状态迁移（transfer/retain/complete）保持原有 CAS 条件，只把表和列名替换为 step 上的 cleanup 状态；witness 别名保持原生成字段名，调用方语义不变。
- GC 的待清理调度、image/supply collector 唯一性、direct policy retirement、release/discard/capture_discard/snapshot_delete 仍按原路径推进。
- `cleanup_intents` 不再有独立行；终态 operation 的清理状态随原 step 保留，独立清理仍使用自己的 operation/step。

## 验证

在 `/home/woxQAQ/sandbox-101` 默认 dev shell 执行：

```bash
just generate-sql
python3 -I scripts/check-sql.py
GOWORK=off go -C haven vet ./...
GOWORK=off go -C haven vet -tags=integration ./...
GOWORK=off go -C haven vet -tags=privileged ./...
GOWORK=off go -C haven vet -tags=guest_image ./...
GOWORK=off go -C haven test ./...
GOWORK=off go -C haven test -tags=integration ./integration/workflows/
GOWORK=off go -C haven test -race ./supply/... ./gc/... ./machine/... ./sandbox/...
GOWORK=off go -C haven golangci-lint run ./...
```

- `check-sql.py`：30 个 generated 文件与 pinned generator 一致；基线 **15** 张业务表。
- 普通套件：除 image 包两个既有原生权限失败外全部通过。两个失败仍是 `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`（需要 effective UID 0 保留 ownership）与 `TestActualSharedOCIHardlinksAndMetadata`（缺 `security.capability` xattr），本次未运行 required-native 门禁。
- integration workflows：通过（60.5s），覆盖 image cleanup 部分移交、release 原子退休、supply cleanup、GC 批量和 direct policy。
- 定向 `-race`：supply、gc、machine、sandbox 全部通过（sandbox 93.2s）。
- `golangci-lint run ./...`：0 issues。
- `just smoke`、真实 VM、跨 UID 与完整 required-native 未运行：当前主机缺 effective UID 0、`security.capability` 与 guest 镜像材料。

## 剩余

阶段 4b 删除 `resource_refs`，阶段 4c 删除 `quota_refs`，随后阶段 5 复算宿主预算。当前 `resource_refs` 仍承担 warm、capture、backing、step 与 image 依赖，`quota_refs` 仍承担额度持有人证明。
