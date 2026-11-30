# 030 阶段 4b：holder 由业务行推导

## 结果

基线从 15 表降到 14 表（`user_version` 6 → 7），删除通用 `resource_refs` 及其 `current_resource_refs` 唯一索引。`quota_refs` 与 `host_capacity_reservations` 未在本阶段改动。

14 张业务表：`operations`、`operation_steps`、`tenants`、`sandboxes`、`vms`、`vm_generations`、`images`、`image_caches`、`snapshots`、`snapshot_source_leases`、`host_capacity_reservations`、`quota_resources`、`quota_refs`、`deletion_claims`（另计 Goose 的 `goose_db_version`）。

`operation_steps` 新增三个窄类型列，用来固定原本只能由通用引用行表达的身份：

| 列 | 语义 |
|---|---|
| `image_digest` | step 冻结的镜像身份副本（resource、supply、supply_cleanup、fork、capture、discard）；加载时与不可变输入比对，空串表示该 step 不承担镜像依赖 |
| `source_vm_id` | capture step 的冻结源 VM；`CHECK((source_vm_id='') OR (action='snapshot'))` 限定只有 capture（`action='snapshot'`）可携带 |
| `source_operation_id` | claim step 继续的原操作；`warm_claim` 到 refill 的唯一归属锚 |

配套部分索引：`capture_steps_by_source_vm`、`steps_by_image`、`claim_steps_by_source`。

## holder 推导表

| holder | 推导来源（唯一权威） |
|---|---|
| vm 当前归属 | `sandboxes(vm_id, state<>'terminated')` 与 `operation_steps(cleanup_resource_kind='vm', cleanup_status IN ('armed','pending'))` 的并集必须恰好 1（`CountVMOwnerHolders`） |
| vm × image | `vms.generation_operation_id` 指向的 `resource` step 的 `image_digest`（`CountVMImageHolder`） |
| step × image | 同 operation 上 `image_digest` 相等的 step 行（`CountStepImageHolder`） |
| snapshot × image | `snapshots` 发布行与其 `capture_operation_id` 对应 capture step 的 `image_digest`（`CountSnapshotImageHolder`） |
| capture × vm | `operation_steps(step_key='capture', source_vm_id=vm)`，仅当该 capture 的 raw 输出清理未 `done`（`VMCaptureSteps`、`CountVMSourceCaptureStep`） |
| snapshot 全部 holder | 发布行（`manifest_hash` 非空且 `deleting=0`）∪ 已接纳的 `snapshot_delete` step ∪ `vm_generations(memory_path<>'')` backing ∪ `snapshot_source_leases` ∪ `state='paused'` 的 sandbox（`CountSnapshotHolders`） |
| snapshot 发布持有者 | `snapshots` 行自身在 `deleting=0` 时（`CountSnapshotPublicationHolder`） |
| snapshot 删除持有者 | `cleanup_resource_kind='snapshot'` 且 `cleanup_status IN ('armed','blocked','pending','transferred')` 的 `snapshot_delete` step（`CountSnapshotDeletionHolder`） |
| snapshot 非目录 holder | 删除 step ∪ backing ∪ paused sandbox，排除快照证件行自身（`CountSnapshotLiveHolders`，供未发布 capture discard 使用） |
| backing × snapshot | `vm_generations(deleted_at IS NULL, memory_path<>'', source_snapshot_id=snapshot)`；backing step 由 generation 的 `operation_id` 定位（`SnapshotBackingHolders`、`CountSnapshotBackingHolder`） |
| sleep × snapshot | `sandboxes.snapshot_id=snapshot` 的行（`CountSleepHolder`）；pause capture 时安装，publish running 或 release 墓碑退休时清空 |
| warm 未领取 | refill supply step `succeeded` + 同 operation 的 `link:clone` step `succeeded`（携带 VM）+ 该 VM 的 sandbox 仍 `provisioning` + 不存在 `warm_claim`（`source_operation_id=refill`）+ 不存在已接纳的 `supply_cleanup`（`ListWarmHolders`、`CountWarmHolder`、`CountWarmVM`、`CountWarmSnapshot`、`CountWarmIdentity`、`CountWarmMembers`） |
| warm 已领取 | 存在 `warm_claim` step 且 `source_operation_id=refill`（`CountWarmClaimAnchor`）；同一 anchor 与 slot 赋值就是交接本身 |
| generation / 原资源 step | `vm_generations(vm_id, operation_id, step_key='resource')`（`CountGenerationHolder`） |
| checkpoint | `snapshots.published=1`；3a 起 checkpoint 身份就是快照 id，没有绑定行 |
| cleanup 责任 | step 行的 `cleanup_id`/`cleanup_resource_*`/`cleanup_status`/`cleanup_witness_hash`（4a） |

未知或不完整的身份集合一律阻断：推导查询的 `COUNT` 必须等于冻结输入声明的数量，否则返回冲突/人工恢复错误，不把缺失行当作「无持有者」。

## 删除的通用接口

- `quota/inventory.go` 整文件删除：`ResourceReference`、`ResourceHolderIDs`、`CountResourceHolders`、`CountResourceReference`、`AddResourceReference`、`RemoveResourceReference`、`TransferResourceReference`、`ActiveSnapshotReferences`。
- `quota/queries.sql` 中所有 `resource_refs` 读写块删除；`quota` 只保留费用与容量责任。
- GC `graphFence` 中遍历 `resource_refs` 的 `metadata/unknown resource reference root` 校验块删除；FK 违规、source lease、version/backing root 等其它 graph fence 保留。
- 调用点逐个替换：machine（capture、capture cleanup/discard、snapshot、snapshot delete/retirement、restore、release、discard、generation、provision）、supply（admission、admit、refill、cleanup、pool）、sandbox（provision admission/transaction、fork、lifecycle pause/resume/rollback/release、warm claim）、gc（roots、snapshot）。
- 新增 `machine/holders.go` 与对应私有 sqlc 查询集中表达上述推导；`supply` 的 warm 推导集中在 `supply/queries.sql`，`gc` 的快照活跃引用改为 `CountActiveSnapshotReferences` 业务查询。

## 行为变化

- 仓库中不再有「写引用 / 移引用」这一步：责任转移靠业务行状态与 step 列的原子更新，例如 warm 领取是 `warm_claim` anchor + `AssignWarmSandbox`；snapshot 删除接纳是 `snapshots.deleting=1` + step 的 `cleanup_*`。
- `supply.SelectWarm` 从「删除 warm 引用」改为只读核验：在写入前确认成员仍未领取且与冻结 reservation 一致；交接本身由同事务的 anchor 与 slot 赋值完成。
- pause 在 capture 时把快照身份安装到 `sandboxes.snapshot_id`（保留当前 VM 归属），使「源释放证明」不再需要 sleep 引用；`PublishRunningSandbox` 与 release 墓碑退休都会清空该绑定，所以 running 的 sandbox 不持有 sleep 快照，失败 resume 的补偿仍能读回 paused 源。
- slot 复用的 provision 行保留前一行的 `snapshot_id`，直到 publish running 才退休；`resume` 期间 sleep 归属由此连续。
- capture holder 只在 raw 输出清理完成前存在；`capture_discard`、`capture_cleanup`、`release` 的 `CompleteTransferredCleanup("capture:<op>")` 使 `cleanup_status='done'` 后不再计入。
- `machine.Backings` 用 generation 行的 `operation_id` 定位 backing step，`BackingHolder` 仅保留为费用 holder id（provision 路径为 VM id，restore 路径为 operation id），不再与引用行 ID 比较。
- `snapshot_delete` 接纳与退休不再转移/删除引用：发布行 `deleting` 标记与 step 的 cleanup 状态共同表达交接，费用转移保持不变。
- `Success`/`Failed` 路径的顺序仍是「持久意图 → 外部效果 → 核验 → 原子交接」；删掉的只是镜像两侧的通用登记行。

## 验证

在 `/home/woxQAQ/sandbox-101` 默认 dev shell 执行：

```bash
GOWORK=off just generate-sql
python3 -I scripts/check-sql.py
GOWORK=off go -C haven vet ./...
GOWORK=off go -C haven vet -tags=integration ./...
GOWORK=off go -C haven vet -tags=privileged ./...
GOWORK=off go -C haven vet -tags=guest_image ./...
GOWORK=off go -C haven test ./...
GOWORK=off go -C haven test -tags=integration ./integration/workflows/
GOWORK=off go -C haven test -race ./supply/... ./gc/... ./machine/... ./sandbox/...
cd haven && GOWORK=off golangci-lint run ./...
```

结果：

- `check-sql.py`：`PASS: 30 sqlc files match the pinned generator`；基线 **14** 张业务表，`PRAGMA user_version` = **7**（`store.Version`）。
- `go vet`：默认与 `integration`/`privileged`/`guest_image` 三个 tag 组合均无输出。
- 普通套件：除 image 包两个既有原生权限失败外全部通过。两个失败仍是 `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`（需要 effective UID 0 保留 ownership）与 `TestActualSharedOCIHardlinksAndMetadata`（缺 `security.capability` xattr），本次未运行 required-native 门禁。
- integration workflows：通过（58.7s），覆盖 VM 责任原子转移、restore 目标接纳、release 原子退休、warm 队列与 supply cleanup。
- 定向 `-race`：`./supply/... ./gc/... ./machine/... ./sandbox/...` 全部通过（supply 20.1s、gc 22.5s、machine 104.6s、sandbox 81.9s）；sleep 绑定改造后的复跑为 supply 25.9s、gc 31.4s、machine 133.6s、sandbox 97.7s，其中 sandbox 一次并发失败于 `TestHavenForkBatchSourcesAndDelivery`（39.3s），单跑通过（19.5s），随后 `-race ./sandbox/` 复跑通过（62.1s），`-race -count=3 -run TestHavenForkBatchSourcesAndDelivery` 三次通过（60.1s）。该用例是与并发负载相关的既有超时敏感用例，本次未改动其断言。
- `golangci-lint run ./...`：0 issues。
- `just smoke`、真实 VM、跨 UID、guest 镜像与完整 required-native（`SANDBOX_REQUIRE_EROFS_TESTS=1`）未运行：当前主机缺 effective UID 0、`security.capability` 与 guest 镜像材料。

## 测试改造

原先断言 `resource_refs` 的用例改为断言具体业务行，覆盖范围不变：

| 用例 | 现在核验的对象 |
|---|---|
| `gc/roots_test.go` | 用用途未知的 `snapshot_source_leases`（step_key=`supply`）制造未知持有者，GC 仍阻断并保留 supply 责任 |
| `gc/admission_test.go`、`supply/cleanup_test.go`、`sandbox/warm_claim_*_test.go` | `supply.ResourceUsage.WarmMembers` 与 `LoadPoolReservation` 状态代替 warm 引用计数 |
| `sandbox/lifecycle_checkpoint_test.go` | 发布快照行与其 capture step 见证一致，代替 checkpoint 引用 |
| `sandbox/activation_test.go` | `sandboxes(id,state,snapshot_id)` 的 paused sleep 绑定 + 费用引用 |
| `machine/snapshot_delete_*_test.go` | 触发器改为拦 `operation_steps.cleanup_status`/`cleanup_resource_kind` |
| `machine/discard_workflow_test.go`、`integration/workflows/vm_responsibility_test.go` | 用第二个引用同一 VM 的 sandbox 行制造外来持有者 |
| `machine/capture_cleanup_test.go`、`machine/release_workflow_test.go` | capture step 的 `source_vm_id`/`image_digest` 与 `cleanup_status` |
| `machine/capture_discard_admission_test.go` | 外来 `snapshot_source_leases` 行阻止 capture discard |
| `integration/runtime_lifecycle_test.go` | 从 refill/link/sandbox/claim anchor 观察 ready pool VM |
| `integration/workflows/vm_lifecycle_test.go` | 原子性改为 step 的 VM/镜像身份、generation 镜像与 sandbox 归属一致 |
| `integration/workflows/restore_target_test.go` | 触发器改为拦 `snapshot_source_leases` 插入 |

## 剩余

阶段 4c 删除 `quota_refs`（额度持有者由 sandbox slot/模式、sleep/publication、未终态 step 冻结预算、generation backing 与 cleanup step 推导），随后阶段 5 复算宿主预算。`quota_refs` 目前仍承担全部费用持有者证明，sleep/warm/backing 的成本交接未改。
