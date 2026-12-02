# 030 阶段 6：当前态硬删收尾

## 结果

落实 030「按业务键硬删只表达当前占用的行」：`vms`、`vm_generations`、`snapshots`、`snapshot_source_leases`、`quota_resources`、`image_caches` 六张表的退休写入从 `UPDATE ... SET deleted_at` 改为带原归属条件的 `DELETE` + `RequireOne`，`deleted_at` 列与 `active_id`/`active_vm_id`/`active_snapshot_id`/`active_resource_key` 五个生成列及其附属双索引全部删除。表数不变（12 张），baseline 仍是 v0，不做旧库迁移；旧布局库由启动 probe 拒绝，走人工恢复。

`deletion_claims` 不删行：回执是被 `ReadDeletionHistory` 刻意读取的历史证据，没有「删除」可硬。`deleted_at` 的实质是认领失效标志，改列 `claimed INTEGER NOT NULL DEFAULT 1`；`current_deletion_paths` 唯一索引改 `WHERE claimed=1`；`RetireDeletionReceipt`/`SettleMatchingReceipt`（原 `DeleteMatchingReceipt`）改 `SET claimed=0` 匹配原 `receipt_hash`；`LiveDeletionHash` 改 `WHERE claimed=1`。

退休行的唯一性约束改为普通唯一：`vms.id`、`snapshots.id`、`vm_generations.instance`、`image_caches(builder,diff_id)`、`quota_resources(tenant_id,kind,resource_key)` 直接约束全部行（无退休行后二者等价）；`vm_generations.memory_path` 保留 `WHERE memory_path<>''` 部分唯一。

## 退休后读取者改道

计划列举的三处刻意读退休行的路径全部改道：

| 原读取 | 改道 |
|---|---|
| `CountCaptureOwner`（capture_proofs、snapshot_retirement、snapshot_delete_workflow、restore）读退休 `snapshots` 行核对原 capture 归属 | 新 `countCaptureOwnerInTx` 读原 capture operation 的冻结输入（`CaptureInput.Request.TenantID` + `Snapshot.ID`），复用 `LoadCaptureInTx` 的完整重验（input hash、身份、source VM/镜像一致性） |
| `SnapshotPublicationByID`（checkpoint 投影 fork-by-id 回退）读退休行取 `published=0` | 行硬删后 `GetSnapshot` 返回 `sql.ErrNoRows`，与 `published=0` 殊途同归；行为不变 |
| `SumImportCacheBytes`（`verifyImportCharges` 的 landed 求和）读全部（含退休）`image_caches` 行 | 删除该查询；landed 改读 import step 进度里单调累加的 `funded_bytes`（见下） |

`SumImportCacheBytes` 的语义不能简单换成「从 step 冻结 layers 求和」：复用其他 import 已有缓存的层带 witness 但从未从本 import 的预留扣减，按层求和会高估 landed。实施改为 `imageImportState.FundedBytes`：在本 import 真正插入 `image_caches` 行的同一事务累加（复跑时已存在的行只核验不重复累加），`transitionImport` 增加单调守卫（`funded_bytes` 不许回退）。`verifyImportCharges` 的不变量变为 `images.host_bytes == reservation - funded_bytes`，与原语义逐点等价且不再依赖退休行。

## 测试与检查调整

- 原子性触发器 `UPDATE OF deleted_at` 改拦 `DELETE`（`vm_responsibility_test`、`vm_lifecycle_test`、`discard_workflow_test`、`capture_discard_workflow_test`、`snapshot_delete_workflow_test`、`restore_test`、`restore_target_test`）；`deletion_claims` 改拦 `UPDATE OF claimed`。
- `snapshotDeleteCost` 的「permanent owner」断言改为按删除是否已提交设定期望：完成事务才物理删除 `snapshots` 行（`completeSnapshotDelete` 在 `files_removed → complete` 交接删行），阻断/拒绝路径下行仍在。
- `quota/cost_test.go` 的退休历史断言（`deleted_at IS NOT NULL` 计数）改为键完全释放（行计数为 0），键复用与重复退休拒绝的用例不变。
- `integration/workflows/restore_lifecycle_test.go` 的 `source-lease-fk` 子测试随 `snapshot_source_leases → snapshots` FK 删除而失效，改写为 `source-lease-blocks-delete`：持有 lease 的快照经 `AdmitSnapshotDelete` 准入被拒绝（代码层闸门，与既定 FK 政策一致）。
- `lifecycle_restore_test.go` 的「retired while still published」破坏注入从软删 lease 改为 `DELETE FROM snapshot_source_leases` 硬删。
- `scripts/check-sql.py` 无需改动（`DELETE FROM` 边界在阶段 2 已放开）；`haven/store/README.md` 软删段与 `DELETE FROM` 边界段、`haven/quota/README.md` 责任退出条件表同步改写。

## 验证

在默认 dev shell 执行，均为本变更后的源码：

| 命令 | 结果 |
|---|---|
| `just generate-sql` + `just check-sql` | PASS：30 个 sqlc 生成文件与钉住的生成器一致 |
| `GOWORK=off go -C haven test ./... -p=1 -count=1` | 除两条既有原生缺项外全过；`integration/workflows` 59.049s 通过 |
| `go test`（loom、sdk、types、common、tools） | 全过，0 fail |
| `just integration` | ok（0.440s，7 项 0 跳过） |
| `go test -race`（haven/machine、integration/workflows、store） | 全过（93.764s / 151.795s / 4.917s） |
| `just lint` | 15 项残留均为既有问题（base 12 项 + 在途 VMExecution 嵌入 5 项，其中 roots_test 一项被顺带修复）；本变更 0 新增 |

既有原生缺项（与本变更无关，base commit 复现同样失败）：

- `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`：要求 eUID 0；`unshare -Urm` + `SANDBOX_REQUIRE_EROFS_TESTS=1` 复跑后通过。
- `TestActualSharedOCIHardlinksAndMetadata`：`fsck.erofs` 在本环境解 `system.posix_acl_access` 报 EINVAL；base commit 同样失败，属原生 runner 缺项，按 030 既有门禁继续跟踪。

未运行：`just smoke`、真实 VM 与完整 required-native 门禁（沿用 030 跟踪项）。
