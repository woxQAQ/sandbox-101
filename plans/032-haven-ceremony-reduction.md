# 032：Haven 仪式层收敛

## 背景与判定依据

对 `haven/`（约 45.6k 行非测试 Go）的实现评审结论：核心耐久性语义（operation journal、step 状态机、witness/fence、原子责任交接、recovery 拒绝未知）是真实需求的价格，references 下四份实现（e2b-runtime、microsandbox、substrate、cocoonstack）均未达到同等语义，其中 e2b 的内存模型补丁（`detachedCheckpoints` 等）是缺失持久边界的反证。但实现以最大仪式支付该价格，约 15–20% 体积可在不损失任何不变量的前提下削去。

本计划只处理仪式层，不动任何耐久性语义、公开契约（SDK/`havenctl`）与 schema。Haven 内部包不承诺 BC（AGENTS.md），全部改动为内部重构。

## 范围（四步，各一个 scoped commit，可独立回滚）

### 步骤 1：execution 锁层去仪式

- 删除 `execution.Guard` 接口（等价 `sync.Mutex`，全库无第二实现），各 struct 锁字段改为具体类型。
- 删除 `execution.Availability`（mutex 包 bool），改用 `atomic.Bool`。
- 保留 `Lifetime`（Begin/Close 互斥防 WaitGroup 竞态，真实不变量）与 `KeyedLocks`（引用计数 per-key 锁，约 8 个包使用）。
- `AdmissionGate`、`Workers` 保留，仅把其中的 Guard 字段换为标准库原语。

### 步骤 2：单实现接口收敛为函数字段

事实依据（已逐接口核对实现数）：约 16 个接口为单一生产实现且无 test fake，是替换点仪式。收敛为 `func` 类型字段（由 `internal/application` 装配时注入 method value）。**不能**收敛为具体类型：实现方 `sandbox` 已 import `machine`，具体类型会造成 import cycle。函数字段同时消灭原注释防御的 typed-nil 陷阱。

收敛对象（单一生产实现）：

- machine/ports.go：`SandboxOwnershipReader`、`SupplyCleanupAuthority`、`ActivationProofs`、`SnapshotUsageReader`、`ProvisionOwnershipReader`、`ProvisionParticipant`、`StopParentAuthority`、`StopOwnershipReader`、`VMReclamationOwnershipReader`、`VMReclamationParticipant`、`VMUsageReader`、`LifecycleParentAuthority`、`CaptureDiscardOwnershipReader`（13 个）
- sandbox：`provisionalSpecParent`
- supply：`BareProvisioner`、`CleanupOwnershipReader`

保留（真实替换点）：

- `ProvisionBackend`（多个 fixture/测试替身）、`ReleaseParentAuthority`（两个生产 admission）
- sandbox：`SandboxBackend`、`ActivationBackend`、`ActivationGuest`、`EgressBindings`、`LifecycleBackend`、`ForkBackend`（fixture 替身）、`ProvisionTargetValidator`（三个生产实现）
- supply：`SupplyBackend`、`SupplyGuest`

### 步骤 3：recovery/reconcile 单一注册点

- `internal/recovery/workflows.go` 的 20+ 分支 switch 与 `internal/reconcile/service.go` 的 routes 列表收敛为一份 `map[stepKey]{loader, resume}` registry，校验与派发共用注册表。
- 新增 step kind 只改一处；未知 kind 保持明确拒绝（"不在 registry 即拒绝"），行为不变。
- registry 放置位置按现有 import 方向在实施时确定，不预设。

### 步骤 4：命名词汇表收敛

词汇约定：基础名 `<verb>.go` = service + 类型；后缀仅限 `_admission` / `_workflow` / `_proofs` / `_cleanup`；每个逻辑操作独占动词。全部文件级移动/拆分，**公开符号改名 = 0**，测试文件随动。

machine/：

| 现文件 | 目标 |
|---|---|
| `snapshot_deletion.go` | → `snapshot_delete.go` |
| `snapshot_retirement.go` | 并入 `snapshot_delete_workflow.go` |
| `release.go` | → `release_admission.go` |
| `discard.go` | → `discard_admission.go`（`discard_test.go` 随动） |
| `stops.go` | → `stop.go` |
| `stop_workflow.go` | 拆出 `stop_admission.go`（AdmitStop/AdmitForParent），proof+run 留 workflow |
| `captures.go` | → `capture.go` |
| `capture_cleanup.go` | 拆三份：service+类型 / `capture_cleanup_admission.go` / `capture_cleanup_workflow.go` |
| `capture_proofs.go` | `CaptureCleanupTarget`/`CaptureCleanupProof` 移入 cleanup admission |
| `snapshot.go` | → `snapshot_records.go` |
| `provisioning.go` | → `provision.go` |

sandbox/：

| 现文件 | 目标 |
|---|---|
| `lifecycle_restore.go` | → `provision_restore.go`（接收者是 `Provisioner`，属 provision 族） |
| `provisioning.go` | → `provision.go` |
| `lifecycle.go` | `RollbackInput` 移入 `lifecycle_rollback.go` |
| `lifecycle_release.go` | `WarmClaimAdmission.ReleaseDestination` 移入 `warm_claim_admission.go` |

保留不动：`capture_discard_*`（与 cleanup 语义不同且改名撞车）、lifecycle 五命令文件、`participants.go`。

## 明确不做

- `faultPoint` 测试钩子（贯穿构造函数签名，改动面大收益小，留作后续独立事项）。
- sqlc 私有 dbgen 的 `GetStep` ×6 伪重复（生成代码层面，动它要动 sqlc 布局）。
- 服务命名两套风格（动词派生 vs 名词）的统一（涉及公开符号，不在本轮）。

## 验证边界

- 每步完成后跑 `just test`（覆盖 internal 包、组件与跨服务工作流）。
- 全部完成后跑一次 `just test-race` 收尾。
- 不跑 `just integration` / `test-native` / `smoke`：四步不改协议、不改跨服务行为、不碰镜像工具。行为不变性由现有测试套件保证。
- 证据记录到 `plans/evidence/032-ceremony-reduction.md`，绑定实际命令与结果。

## 回滚粒度

四个独立 scoped commit：`refactor(haven): ...` 各步互无依赖（步骤 4 的文件移动与步骤 1–3 的符号改动叠加在同一批文件上，顺序执行即可；若单步有争议可 revert 对应 commit）。
