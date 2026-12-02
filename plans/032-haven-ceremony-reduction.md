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

### 步骤 2：单实现端口统一为 SandboxCollaborator（实际执行与计划的偏差）

- 实施中用户要求彻底重构而非逐端口平移：10 个端口类型（ownership reader、proof reader、participant）的实现全部来自同一个协作者——sandbox 的零字段证明结构体。统一为 `machine.SandboxCollaborator`（15 个 func 的单一 struct）与 `machine.SupplyUsage`（2 个 func），装配从 10 处缩到一处：`sandbox.Collaborator()` 与 `supply.Usage()` 工厂归属实现方。
- 消费方只调用自己需要的 func；"capability unavailable" 检查按 func 粒度（比按端口粒度更精确），顺带消除了既有的多行 nil 检查格式伤疤。
- 保留为接口的：断言式 authority 接口（`StopParentAuthority`、`SupplyCleanupAuthority`、`LifecycleParentAuthority`——经 `parent.(X)` type assertion 消费，func 化会使断言失败）与 `ReleaseParentAuthority`、`ProvisionBackend`（fixture 替身边界）、sandbox 的 backend/guest 六件套、`ProvisionTargetValidator`、`SupplyBackend`、`SupplyGuest`。
- `supply.CleanupOwnershipReader` 并入 SandboxCollaborator；`supply.BareProvisioner` 收敛为 2-func struct。

### 步骤 3：recovery 单一注册点（实际执行与计划的偏差）

- 实施时发现 reconcile 的派发 routes 已经是 `internal/application` 装配的数据驱动 method-value 列表（`[]reconcile.ResumeWorkflow`），按 operation ID 逐个尝试而非按 step key 查找；强行与 recovery 共用注册表会扭曲 dispatch 语义。
- 因此 registry 只覆盖真正列举式的那一处：`internal/recovery/workflows.go` 的 20+ 分支 switch 收敛为一份 `map[string]proofLoader`（泛型 adapter 处理 DBTX / TransactionalDB 签名差异）。新增 step kind 只改一处；未知 kind 保持明确拒绝。需要 origin 元数据（resource）、自带输入语法（activate、resource_link）或无需证明（configuration、lease、checkpoint_delete）的特殊分支保留显式代码。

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

## 证据

实施与验证记录见 [evidence/032-ceremony-reduction.md](evidence/032-ceremony-reduction.md)。

## 回滚粒度

四个独立 scoped commit：`refactor(haven): ...` 各步互无依赖（步骤 4 的文件移动与步骤 1–3 的符号改动叠加在同一批文件上，顺序执行即可；若单步有争议可 revert 对应 commit）。
