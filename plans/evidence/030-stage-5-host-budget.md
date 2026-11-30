# 030 阶段 5：宿主预算由资源和已接纳步骤重建

## 结果

基线从 13 表降到 **12 表**（`user_version` 8 → 9），删除宿主预留表 `host_capacity_reservations` 及其 `current_capacity_owners` 唯一索引。`quota_resources`（租户费用）保持不动：本阶段只处理宿主磁盘/内存/vCPU 预算。

12 张业务表：`operations`、`operation_steps`、`tenants`、`sandboxes`、`vms`、`vm_generations`、`images`、`image_caches`、`snapshots`、`snapshot_source_leases`、`quota_resources`、`deletion_claims`（另计 Goose 的 `goose_db_version`）。`haven/store/migrations_test.go` 的 `TestSQLiteBaselineTableInventory` 在真实迁移后的库上断言这份清单、数量与 `PRAGMA user_version`。

## 预算推导

预算不再是独立账本，而是每类责任行自己的 **checked copy**：写入发生在接纳事务，核验路径用同一组数字比对冻结输入。`quota.HostUsage`（`haven/quota/queries.sql`）在调用者已持有的 SQLite 读快照中一次求和三个维度。

| 维度 | 责任行 | 何时计入 | 何时退出 |
|---|---|---|---|
| 宿主磁盘 bytes | `vms.host_bytes` | `vms.deleted_at IS NULL` | 该 VM 行被可信删除（discard/release 完成）后 |
| | `operation_steps.host_bytes` | step 未终态；或它创建的 `vm_generations` 仍保留；或 step 已 `failed` 但仍持有 live candidate（部分落盘的 restore） | 上述三个条件都不成立时 |
| | `snapshots.host_bytes` | `snapshots.deleted_at IS NULL` | 快照行退休后 |
| | `images.host_bytes` | 行存在（未发布 = 未落地上界；已发布 = 仍欠的未落地余量） | 导入意图被可信清理删除，或落地时同事务扣减 |
| | `image_caches.host_bytes` | `deleted_at IS NULL` | 缓存行软删后 |
| 内存 MiB | `vms.host_memory_mib`（`shape.MemoryMiB+128`，含 margin）、`operation_steps.host_memory_mib` | 同上 | 同上 |
| vCPU | `vms.host_vcpus`、`operation_steps.host_vcpus` | 同上 | 同上 |

各峰值上界沿用原接纳公式，未因删表而减小：

| 责任 | 冻结位置 | 上界 |
|---|---|---|
| VM 运行预算 | `vms`（`AdmitCandidate` 写入） | `disk<<20` +（restore 时再加 `memory<<20`）；memory = `shape.MemoryMiB+128`；vCPU = `shape.VCPUs` |
| restore 复制峰值 | `operation_steps(step_key='resource').host_bytes` | `(memory+disk+64)<<20`，在接纳事务由 `quota.SetStepHostCharge` 冻结 |
| fork 批量预测 | `operation_steps(step_key='fork_group')` | 每分支 `(memory+disk+64)<<20` 求和；分配事务用 `ClearStepHostCharge` 把责任交给各分支行 |
| 捕获/发布峰值 | `snapshots.host_bytes` | `(2*memory+disk+224)<<20` |
| 导入未落地上界 | `images.host_bytes` | `MaxBytes*4 + MaxFiles*8192 + 32<<20`；每落地一层同事务扣减其物理字节并写入 `image_caches.host_bytes` |
| 已落地层缓存 | `image_caches.host_bytes` | 该层 witness 的物理字节 |

同一逻辑 VM 只计一次：运行预算只在 `vms` 行，`vm_generations` 不重复计；各代仍占用的磁盘/backing 由 4b 的 generation 行与 `snapshots`/`snapshot_source_leases` 表达。未知或缺失证明不会被当作 0：查询失败向上返回，`SetStepHostCharge`/`ClearStepHostCharge`/`CountStepHostCharge` 全都是精确匹配的 `execrows`/`one`，行数不为 1 时拒绝而不是静默跳过。

```mermaid
flowchart LR
  A[接纳事务: writer lock + sqlite 快照] --> B[quota.HostUsage 求和]
  B --> C{vms + 未终态/被保留/失败留候选的 step + snapshots + images + caches}
  C -->|上界可容纳| D[同事务冻结本次上界到 step 或新行]
  C -->|不可容纳| E[ErrExhausted]
  D --> F[提交后才执行效果]
  F --> G[核验落地字节: 同事务缩小 images.host_bytes / 写入 cache 行 / 清 step 预测]
```

## 删除的接口

- `haven/quota/capacity.go`：`CapacityUsage`、`ReservedCapacity`、`Reservation` 类型与 `params()`、`Reserve`、`ReleaseReservation`、`ReleaseMatchingReservation`、`TransferStorageReservation`、`DeductReservationBytes`、`ReservedBytes`、`CountReservation`、`CountMatchingReservation` 全部删除；改为 `HostBound{Bytes,MemoryMiB,CPUs}`、`HostUsage`、`SetStepHostCharge`、`ClearStepHostCharge`、`CountStepHostCharge`。
- `haven/quota/queries.sql`：`InsertReservation`、`DeleteReservation`、`DeleteMatchingReservation`、`CountReservation`、`CountMatchingReservation`、`ReservedBytes`、`ReservedCapacity`、`DeductReservationBytes`、`TransferStorageReservation` 删除；新增 `HostUsage`、`SetStepHostCharge`、`ClearStepHostCharge`、`CountStepHostCharge`。租户费用查询未改。
- 调用点替换：machine（provision/generation、capture admission、capture discard、snapshot delete/retirement、restore、release、discard、`ReleaseReservation("restore:")` 的 generation 退休分支）、sandbox（provision admission/transaction、fork admission/workflow、lifecycle restore/resume/rollback）、image（import admission/materialize/publish、cleanup、inventory、catalog）、gc 与 supply 的准入读取。
- 新增窄查询不做通用引用：`machine.CountVMHostCharge`/`CountSnapshotHostCharge`、`image.DeductImportHostBytes`/`GetImportHostCharge`/`SumImportCacheBytes`/`CountImportHostCharge`/`CountCacheHostCharge`。

## 行为变化

- 接纳与冻结变成同一次写入：读到的预算总和与随后写入的行是同一组数字，不再有「先预留、后写行」的两步。两个并发接纳仍由既有 `storeWriteMu`/admission gate 与 SQLite 快照串行化，先读后写都在同一个事务里，因此不能共用同一份容量。
- 责任退出改为生命周期驱动，不再有显式释放调用：VM 行删除、generation 退休、快照退休、缓存软删、导入意图清理各自结束自己那一份。restore 复制峰值因此随 generation 保留（与旧 `restore:<op>` 相同跨度），不再有 `ReleaseReservation` 分支；`failed` 但仍持有 live candidate 的 restore 继续计入，覆盖部分落盘。
- 落地缩减只作用于拥有该字节的行：层缓存落地时在写 cache 行的同一事务扣减 `images.host_bytes`，`verifyImportCharges` 核验 `reservation == 已落地 + 余量`，不符即 `ErrManualRecovery`，不会因为缺行而把未落地字节当 0。
- fork 批量：接纳时把整批预测冻结到 `fork_group` step，分配事务里各分支先各自冻结自己的 restore 峰值，再用精确金额清掉预测（`ClearStepHostCharge` 精确匹配，金额改变即拒绝）。补偿路径 `retireUnallocatedFork` 同样先清预测再终止占位 sandbox，因此峰值不会在失败后泄漏。
- 旧的 `host_capacity_reservations` 重试语义（同 owner 重复预留、`CountReservation` 之类断言表行）消失；等价断言改为「具体 step/行是否仍带这组数字」。
- `store.Version` 8 → 9；`migrations_test.go` 的拒绝种子同步为 legacy=10、previous v11=11，保留「未知更高版本拒绝并保留现场」。
- `images.host_bytes` 对已发布行保留未落地余量：共享层命中或未落地部分不因发布而清零，属于保守方向（旧模型发布后该行不再计费）。

## 测试改造

新增行为用例（`haven/integration/workflows/host_budget_test.go`）：

| 用例 | 核验的行为 |
|---|---|
| `TestHavenHostBudgetSerializesConcurrentAdmission` | 两个并发接纳恰好一个成功、另一个 `ErrExhausted`；成功后用量等于该 VM 的冻结预算 |
| `TestHavenHostBudgetCountsVMSurvivingRestart` | 关闭并重开服务后，存活 VM 的运行预算仍被复算；第二个 lease 被拒绝 |
| `TestHavenImportLandedBytesSurviveRestart` | 导入中断后余量仍为 `reservation - landed`，重启后不变；继续落地时余量与 cache 物理字节同事务交接 |
| `TestHavenForkBatchPeakSurvivesPartialAllocation` | 超大批次在接纳即被拒；被接纳批次在未分配时按整批峰值计；重启续跑后峰值与分支行同事务交接，最终用量不含预测 |

原有断言改为具体行：

| 用例 | 现在核验的对象 |
|---|---|
| `machine/capture_discard_workflow_test.go`、`machine/snapshot_delete_workflow_test.go` | 触发器改为拦 `snapshots.deleted_at`；负债查询用 `snapshots.host_bytes` |
| `gc/workflow_test.go`、`gc/inventory_test.go` | `host_capacity_reservations` 断言改为 `image_caches.host_bytes>0` 与 `images.manifest IS NULL` |
| `integration/workflows/vm_lifecycle_test.go` | 原子性表清单去掉 `host_capacity_reservations` |
| `integration/workflows/backup_test.go`、`image_service_test.go` | 备份/替换断言改为 `vms.host_bytes>0` / `images.host_bytes` |
| `integration/workflows/restore_lifecycle_test.go` | `cloneLiability` 增加 restore step 的复制峰值检查（跨重启仍在原 step） |
| `machine/ports_test.go` | 插入 `snapshots` 行时带 `host_bytes`，用量断言改用 `quota.HostUsage` |
| `image/cleanup_workflow_test.go` | 清理后按 `images.host_bytes` 计数而非预留行 |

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
GOWORK=off go -C haven test -tags=integration -count=1 ./integration/workflows/
GOWORK=off go -C haven test -race -count=1 ./supply/... ./gc/... ./machine/... ./sandbox/... ./image/... ./quota/...
cd haven && GOWORK=off golangci-lint run ./...
```

结果：

- `just generate-sql` 无差异；`check-sql.py`：`PASS: 30 sqlc files match the pinned generator`。基线 **12** 张业务表，`PRAGMA user_version` = **9**（`store.Version`），由 `TestSQLiteBaselineTableInventory` 断言。
- `go vet`：默认、`integration`、`privileged`、`guest_image` 四个组合均无输出。
- 普通套件 `go test ./...`：除 image 包两个既有原生权限失败外全部通过。两个失败仍是 `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`（需要 effective UID 0 保留 ownership）与 `TestActualSharedOCIHardlinksAndMetadata`（缺 `security.capability` xattr），与本阶段无关。
- integration workflows：通过（56.3s / 74.1s 两次），覆盖 VM 责任原子转移、restore 各中断点复核、release/discard 退休、fork 峰值交接、导入余量、warm 队列与 supply cleanup。
- 定向 `-race -count=1`：supply 12.2s、gc 17.2s、machine 95.1s、sandbox 69.9s、quota 1.8s、image 8.0s（同一两个原生失败）。首轮 `sandbox` 全套 race 曾让 `TestHavenForkBatchCompensatesFailedBirth` 触到用例自带的 15s deadline（`context deadline exceeded`），单跑与整套重跑均通过，判为 race 负载下的既有计时抖动，非本次语义回归。
- `golangci-lint run ./...`：0 issues。

## 未运行 / 风险

- `just smoke`、真实 VM 生命周期、跨 UID、guest 镜像与 `SANDBOX_REQUIRE_EROFS_TESTS=1` 原生门禁未运行：当前主机缺 effective UID 0、`security.capability` 与 guest 镜像材料。
- 预算现在是「读全部责任行」的保守求和，比旧预留表更粗：`images.host_bytes` 的未落地余量在发布后保留（共享层命中时长期存在），批量 fork 在分配窗口内会同时计入整批预测与已接纳分支。满配节点因此可能比旧账本更早拒绝，方向保守但不是等价容量。
- 推导只在 writer lock 内的接纳事务中成立；任何绕过 `quota.HostUsage` 直接写这些列（维护脚本、手工修库）都会改变实际可用容量，且不会有第二次核验兜底。
- 宿主 byte/inode quota 与 cgroup 限制仍是真实使用量的硬保护；本阶段不替代它们，也不因预算收敛而放宽。
- 反向风险：若某个未来路径删除了 `vms`/`snapshots` 行却仍留有磁盘效果，预算会随之退出而少算。当前所有删除路径都经过可信回收证明（claim + inode 核验），新增删除入口必须同样先证明。
