# 030 阶段 4c：费用 holder 由业务行推导

## 结果

基线从 14 表降到 13 表（`user_version` 7 → 8），删除通用 quota 依赖表 `quota_refs` 及其 `current_quota_refs` 唯一索引。`quota_resources` 保持为每个 `(tenant_id, kind, resource_key)` 唯一的当前分配行与唯一租户用量来源；`host_capacity_reservations`（阶段 5）与 4a/4b 已删的 `cleanup_intents`/`resource_refs` 不在本阶段范围。

13 张业务表：`operations`、`operation_steps`、`tenants`、`sandboxes`、`vms`、`vm_generations`、`images`、`image_caches`、`snapshots`、`snapshot_source_leases`、`host_capacity_reservations`、`quota_resources`、`deletion_claims`（另计 Goose 的 `goose_db_version`）。

## holder 推导表

统一入口是 `haven/machine/custody.go` 的 `CostHolder{Kind, ID}`、`CountCostHolders`（完整集合）与 `CountCostHolder`（单个具名责任）。查询在 `haven/machine/queries.sql`，按费用类别各有一组 `Count*CostHolders`/`Count*CostHolder`。

| 费用类别 | holder 集合（唯一权威） | 具体查询 |
|---|---|---|
| `sandbox_slot`/`build_slot`（key = sandbox id） | `sandboxes(state<>'terminated')` 的行；或已接手该 VM 的未终态 `release`/`discard` step（`cleanup_resource_kind='vm'` 且 `cleanup_status IN ('armed','blocked','pending')` 且 `cleanup_resource_id=sandboxes.vm_id`） | `CountSlotCostHolders`、`CountSlotCostHolder`（`sleep:`/`sandbox:`/`cleanup:` 三种 ID 由 sandbox 状态与 step 身份决定） |
| `vm_disk`（key = 原 resource step 的 disk key，source = 原 resource operation） | 原 `resource` step 的 `candidate_resource_id` 所指 VM 的 sandbox 行（`state IN ('provisioning','running')`）；或已接手该 VM 的未终态 `release`/`discard` step | `CountDiskCostHolders`、`CountDiskCostHolder`（`sandbox:`/`cleanup:`） |
| `snapshot`（key = snapshot id） | 快照证件行自身（`manifest_hash` 非空、`deleting=0`，即 publication/checkpoint）∪ 未终态 `snapshot_delete` step ∪ `vm_generations(source_snapshot_id, memory_path<>'')` backing ∪ `snapshot_source_leases` ∪ `sandboxes.snapshot_id` 的 sleep 绑定 | `CountSnapshotCostHolders`、`CountSnapshotCostHolder`（`checkpoint:`/`cleanup:`/`backing:`/`engine_dependency:`/`sleep:`） |
| `pending_storage`（key = `<operation>:<step key>`） | 冻结该预算的 step 自身（`cleanup_status IS NULL OR IN ('armed','blocked','pending')`）；或同一预算的后继 cleanup step（`capture` → `capture_discard`、`resource` → `discard`，且 `cleanup_status IN ('armed','blocked','pending')`） | `CountPendingStorageCostHolders`、`CountPendingStorageCostHolder`（`engine_dependency:`/`cleanup:`） |

无法推导（未知 kind、`vm_disk` 缺 source operation、`pending_storage` key 缺 `<operation>:<step>` 或与其 source 矛盾）一律返回错误，不返回 0。退休顺序固定为「证明完整集合 → 改变业务行 → 复核 → 退休」；集合未知或查询失败保留费用。

## 删除的通用接口

- `haven/quota/references.go` 整文件删除：`CostReference`、`Holder`、`AddCostReference`、`RemoveCostReference`、`TransferCostReference`、`MoveCostReference`、`ReassignCostHolder`、`CountCostReference`、`CountStorageCostReference`、`CountCostHolders`、`CountTenantCostHolders`。
- `haven/quota/queries.sql` 中 `InsertCostReference`、`DeleteCostReference`、`MoveCostReference`、`TransferCostReference`、`CountCostReference`、`CountStorageCostReference`、`CountCostHolders`、`CountTenantCostHolders` 全部删除；`quota` 只保留 `quota_resources`/`host_capacity_reservations` 的写入、核验与退休。
- 调用点逐个替换：machine（provision、capture、capture discard、snapshot、snapshot delete/retirement、restore、release、discard、generation）、sandbox（provision admission/transaction、fork admission/workflow、lifecycle pause/resume/rollback/release、warm claim）、supply（pool、cleanup）、gc（workflow）。

## 行为变化

- 责任转移不再是「写引用/移引用」，而是同事务改变业务行：slot 由 `sandboxes.state`/`snapshot_id` 与 cleanup step 表达；`vm_disk` 由 VM 的 sandbox 归属与 release/discard step 表达；`snapshot` 由 publication、backing、lease、sleep 绑定表达；`pending_storage` 由冻结 step 与其后继 cleanup 表达。
- `machine/snapshot.go` 的 `PinSnapshotSource`/`ReleaseSnapshotSource` 只写 `snapshot_source_leases`，不再带 tenant 或转移费用；source lease 本身就是 snapshot 费用的 holder。
- paused release 的墓碑现在清空 `sandboxes.snapshot_id`：终止行不再声称 sleep 源，快照剩余 holder 只有 publication，sleep cleanup 继续拥有物理退休。`release` 完成的 slot 退休以 `CountCostHolders==0` 为前置。
- 被 release 取代的 resume/pause 在登记 sleep cleanup 时先把 live sandbox 行的 `snapshot_id` 清空，使 sleep 责任只由 cleanup step 承担。
- capture 完成顺序改为：写 publication 与 snapshot 费用 → 登记 raw capture cleanup → 释放源 VM 归属 → 把 capture step 置 `succeeded` → 以完整集合证明 `pending_storage` 的唯一 holder 是该 step → 退休 staging 预算。`capture_discard` 完成在该 step 与源 capture 的 cleanup 都 `done`/`transferred` 之后才退休 staging。
- `fork` 预测预算改为全部分支接纳完成后再 `consumeForkForecast`：先证明预测只剩 group step 一个 holder，再用原 slots/storage/source operation 退休。
- `snapshot_retirement.go` 与 `release`/`discard` 完成路径先核验费用 holder 集合为空（或恰好是当前 cleanup step），再删除费用；集合非空时保留而不是推断为已回收。
- `quota_resources` 的 CAS 条件（`storage_mib`、`sandbox_slots`、`source_operation_id`）与租户用量语义未改：`RetireMatchingCost`/`RetireCost`/`RetireCostAtKey` 保留各自原有条件。
- `store.Version` 7 → 8；`migrations_test.go` 的拒绝种子同步为 legacy=9、previous v10=10，保留「未知更高版本拒绝并保留现场」。

## 测试改造

原先断言 `quota_refs` 的用例改为断言具体业务行，覆盖范围不变：

| 用例 | 现在核验的对象 |
|---|---|
| `quota/cost_test.go` | 同一 key 的唯一当前费用、重复退休被拒、退休后重新计费、历史行保留 |
| `sandbox/activation_test.go` | paused sandbox 的 sleep 绑定 + snapshot 费用行仍计总量 |
| `machine/stop_workflow_test.go` | 磁盘 holder 由 sandbox 行状态派生：把 owner 行置 `terminated` 后 stop 拒绝 |
| `machine/capture_workflow_test.go` | 触发器改为拦 capture 完成事务的真实写入（`snapshots`、`quota_resources`、`vms`、`operation_steps`、`operations`） |
| `machine/snapshot_delete_admission_test.go`、`machine/capture_discard_admission_test.go` | 触发器改为拦 `operation_steps.cleanup_resource_kind`/`cleanup_status='transferred'`；外来 fee holder 用第二个 `capture_discard` step 制造 |
| `machine/capture_discard_workflow_test.go` | 另一个 operation 上的 `capture_discard` step 取代原 registry 篡改，制造同一 staging 预算的第二持有者 |
| `integration/workflows/vm_lifecycle_test.go` | 原子性表清单去掉 `quota_refs`；pending 预算交接改拦 `quota_resources.deleted_at` |
| `integration/workflows/vm_responsibility_test.go` | 去掉 `quota_refs` 退休触发器，保留 `quota_resources`/`vm_generations`/`vms`/`deletion_claims`/step 触发器 |
| `integration/workflows/restore_test.go` | backing 交接改拦 `vm_generations.memory_path` 赋值 |

## 验证

在 `/home/woxQAQ/sandbox-101` 默认 dev shell 执行：

```bash
just generate-sql
python3 -I scripts/check-sql.py
GOWORK=off go -C haven vet ./...
GOWORK=off go -C haven vet -tags=integration,privileged,guest_image ./...
GOWORK=off go -C haven test ./...
GOWORK=off go -C haven test -tags=integration ./integration/workflows/
GOWORK=off go -C haven test -race -count=1 ./supply/... ./gc/... ./machine/... ./sandbox/...
cd haven && GOWORK=off golangci-lint run ./...
```

结果：

- `just generate-sql` 无差异；`check-sql.py`：`PASS: 30 sqlc files match the pinned generator`。基线 **13** 张业务表，`PRAGMA user_version` = **8**（`store.Version`）。
- `go vet`：默认与 `integration,privileged,guest_image` 组合均无输出。
- 普通套件 `go test ./...`：除 image 包两个既有原生权限失败外全部通过。两个失败仍是 `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`（需要 effective UID 0 保留 ownership）与 `TestActualSharedOCIHardlinksAndMetadata`（缺 `security.capability` xattr）。
- integration workflows：通过（65.4s），覆盖 VM 责任原子转移、restore 接纳、release/discard 退休、capture discard、warm 队列与 supply cleanup。
- 定向 `-race -count=1`：supply 17.3s、gc 19.4s、machine 103.0s、sandbox 84.0s，全部通过。
- `golangci-lint run ./...`：0 issues。

## 未运行 / 风险

- `just smoke`、真实 VM 生命周期、跨 UID、guest 镜像与 `SANDBOX_REQUIRE_EROFS_TESTS=1` 原生门禁未运行：当前主机缺 effective UID 0、`security.capability` 与 guest 镜像材料。
- 推导依赖业务行状态与 cleanup 列的一致性：任何直接改这些行而不满足本阶段身份约定的维护操作都会让费用保留（保守方向），但也会让清理停在可重试状态。
- slot 费用的 holder 以 sandbox id 为 key，同一 sandbox 的旧 slot 费用只有在 sandbox 终止后才可退休；现有 stop/resume/fork/warm 路径均有测试覆盖，但未来新增「复用 sandbox id 的多次 slot 计费」需同时给出终止或明确的目的地。
- `pending_storage` 的 holder 依赖 `<operation>:<step>` 约定与冻结的 step 行；改名或删除仍在计费的 step 会被视为集合不完整并保留费用。
