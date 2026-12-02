# 031 证据：operation 请求动作词表的实施记录

本文件记录 [031 计划](../031-operation-request-actions.md) 的调查结果与验证命令。源码身份为当前工作树（`haven/operation/committer.go` 已由同批重构改名为 `finalizer.go`）。

## 阶段 0：调查命令

```bash
rg -n 'operation\.Request\{' -A4 -g '!*_test.go' haven/                       # 15 处生产字面量（6 文件，haven/internal/** 夹具除外）
rg -n 'NewProvisionOperationRequest' -B6 -g '!*_test.go' haven/               # 资源请求的生产入口
rg -n 'operation\.Intent\{' -g '!*_test.go' haven/                            # 生产公开意图
rg -n 'ResourceFor\(' -g '!*_test.go' haven/                                  # 物理动作的读取点
```

## 表 1：物理动作 × 生产者 × `ResourceRequest` 参数 × 公开命令

| 物理动作 | 生产者 | `Resource` 参数 | 伴随公开命令 |
|---|---|---|---|
| `claim` | `sandbox/claim.go:170-180`（冷启动） | image, shape | `claim` |
| `clone` | `sandbox/claim.go:139-152`（快照领取） | snapshot | `claim` |
| `clone` | `sandbox/fork_batch.go:98-104`（fork 分支） | snapshot | `fork_branch` |
| `clone` | `sandbox/lifecycle_resume.go:102-107`、`sandbox/warm_claim_workflow.go:94-99` | snapshot | 无 |
| `restore` | `sandbox/lifecycle_restore.go:25`、`:77`、`sandbox/lifecycle_rollback.go:233` | sandbox, snapshot, instance, stop | 无 |
| `release` | `sandbox/lifecycle_workflow.go:147-151` | sandbox | 无 |
| `stop` | `sandbox/lifecycle_workflow.go:140-144` | sandbox, instance | 无 |
| `snapshot`（`machine.captureAction`） | `sandbox/lifecycle_workflow.go:163-167` | sandbox, instance | 无 |
| `capture_cleanup` | `machine/resource_models.go:279` | source, stop | 无 |
| `capture_discard` | `machine/resource_models.go:291` | sandbox, source, instance, stop | 无 |
| `discard` | `machine/resource_models.go:305`、`sandbox/fork_workflow.go:482-485` | sandbox, source, instance | 无 |
| `snapshot_delete` | `machine/resource_models.go:318` | snapshot | 无 |
| `image_cleanup` | `image/cleanup.go:119-126` | source / cache | 无 |
| `supply_cleanup` | `supply/cleanup.go:175-181` | source | 无 |

`gc`（`gc/admission.go:44`）与 `image_import`（`image/import_admission.go:39`）是无 `Resource` 的独立 kind。

结论：只有 `claim.go` 两处与 `fork_batch.go` 一处产生 `resource_command`。`Request.Command == nil` 不等于节点作用域：`machine/capture_admission.go:31-46` 是租户作用域的 `resource` kind。

## 表 2：公开命令动作 × 交付义务 × 可否直接提交

| 动作 | 交付义务 | 可提交 | 来源 |
|---|---|---|---|
| `claim` | sandbox | 是 | `sandbox/command_admission.go`、`publication.go` |
| `configure` | sandbox | 是 | 同上 |
| `renew` | sandbox | 是 | 同上 |
| `release` | sandbox | 是 | 同上 |
| `pause` | sandbox | 是 | 同上 |
| `resume` | sandbox | 是 | 同上 |
| `rollback` | sandbox | 是 | 同上 |
| `fork` | 有序分支 | 是 | 同上 |
| `checkpoint` | checkpoint | 是 | 同上 |
| `build` | checkpoint | 是 | 同上 |
| `refill` | 无 | 是 | 同上 |
| `checkpoint_delete` | 无 | 是 | `api/http.go:266-269` 把客户端 `delete_checkpoint` 改写为存储动作 |
| `delete_checkpoint` | 无 | 否（发布拼写） | `operation/identity.go:147-151` |
| `fork_branch` | sandbox | 否（fork 组派生） | `sandbox/fork_batch.go:102-104` |

`refill`、`checkpoint_delete`、`delete_checkpoint` 原先落入 `ValidateDelivery` 的无 `default` 分支，成功交付时不校验任何对象。实施后由 `deliverNone` 显式声明。

## 表 3：`(物理动作, 公开动作)` 配对

| 配对 | 同源参数 | 依据 |
|---|---|---|
| `claim` / `claim` | image, shape | `sandbox/claim.go:170-180` 把 `spec.Image` 与 `command.Shape` 同时写入两侧 |
| `clone` / `claim` | snapshot | `sandbox/claim.go:139-152` 用 `command.SnapshotID` 构造 clone |
| `clone` / `fork_branch` | 无（显式豁免） | `sandbox/fork_batch.go:98-103`：`Resource.SnapshotID` 是本次捕获产物，`Command.SnapshotID` 为空 |

## 实施清单

- `haven/operation/actions.go`（新增）：`delivery`/`commandRule`/`commandActions`、`SubmittableActions`、`resourceActionFields`、`Request.validateResource`、`resourceCommandPairs`、`Request.validateResourceCommand`。
- `haven/operation/request.go`：`validateCommands` 增加公开动作词表检查；`encodeRequest` 依次执行 `validateResource` → `validateCommands` → `validateResourceCommand`；`decodeRequest` 增加 `validateResource`（返回 `ErrManualRecovery`），不重复执行同源比较。
- `haven/operation/publication.go`：`ValidateDelivery` 读取 `commandActions` 的交付义务，未登记动作返回 `ErrManualRecovery`。
- `haven/operation/command_test.go`（新增）：JSON 键集合与类型的白名单核对、`NewIntent` → `AcceptedCommand` 全字段往返、`checkpoint_delete` 发布拼写翻译。
- `haven/operation/actions_test.go`（新增）：六类非法接纳被拒、fork 分支快照差异被接受并往返、损坏的资源参数与未登记交付动作经读路径拒绝。
- `haven/sandbox/command_admission.go`：`switch` 换成 `handlers()` 分发表，`Submit` 只做能力范围检查与查表。
- `haven/sandbox/command_admission_test.go`（新增）：分发表键集合与 `operation.SubmittableActions()` 逐项比对。
- `haven/operation/README.md`：补充两套词表、配对约束与白名单契约。

## 验证

```bash
GOWORK=off go -C haven vet ./...                                            # 无输出
GOWORK=off go -C haven test ./operation/... -count=1                        # ok 0.4s
GOWORK=off go -C haven test ./sandbox/... -count=1                          # ok 36.3s
GOWORK=off go -C haven test ./machine/... ./supply/... ./image/... ./gc/... -count=1
GOWORK=off go -C haven test ./internal/... ./api/... ./integration/workflows/... -count=1 -timeout=300s
GOWORK=off go -C haven test ./... -p=1 -count=1 -timeout=120s                # 全模块
just integration                                                            # ok，7 项通过、0 跳过
```

结果：

- 全模块除 `haven/image` 两条既有原生缺项外全部通过：`TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1` 报 "requires effective UID 0 to preserve ownership"，`TestActualSharedOCIHardlinksAndMetadata` 报 `security.capability` xattr 缺失。两者在计划索引的"完整原生镜像验收"缺项下已跟踪，与本次变更无关。
- `just integration`（`-tags=integration`，含 Rust fixture）7 个顶层用例通过：HTTP 契约与幂等、冻结失败格式化、Rust agent relay 与 keyed replay、raw forward 半关闭、长路径 transport、preview raw forward。
- 未运行：`just smoke`、真实 VM、`SANDBOX_REQUIRE_EROFS_TESTS=1` 的 required-native 门禁。这些缺项不因本计划改变。
