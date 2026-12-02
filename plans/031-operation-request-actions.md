# 031：operation 请求的动作词表显式化与重复收敛

## 状态与范围

**IMPLEMENTED**。本计划处理 `haven/operation` 请求文档（`Request`/`Intent`/`ResourceRequest`）中的名称重叠与词表缺失，不改变冻结文档的键集合、schema、HTTP 契约或 Loom/guest 机制。阶段 0–D 已实施，命令与结果见 [证据](evidence/031-request-action-tables.md)。

范围：

- 生产代码：`haven/operation/{request.go,command.go,identity.go,publication.go,finalizer.go}`；15 处生产 `operation.Request{` 字面量（6 个文件）与 6 处生产 `operation.Intent{` 字面量（含 dataplane 与 `sandbox/lease.go` 中设置 `ObservedGeneration` 的宿主侧意图），清单见阶段 0。
- 文档：`haven/operation/README.md`，必要时 `docs/durable-workflows.md`。

前置阅读：`docs/durable-workflows.md`、`docs/engine-integration.md`、`haven/operation/README.md`。029 已把请求收敛为单文档，本计划在其上做语义层收敛，不动持久化形态。

## 诊断

按"是否应该消除"排序。前两项是真缺陷，后两项是应当保留的冗余。

### 1. `Request.Action` 一个字段承载两套词表（真缺陷）

`kind()`（`haven/operation/request.go:46-64`）已经把 `Request` 分成五种形状，但 `Action` 的语义随形状改变：

| kind | 形状 | `Action` 的语义 |
|---|---|---|
| `command` | 仅 `Command` | 公开动作，且被强制等于 `Command.Action`（`request.go:57-59`） |
| `resource` | 仅 `Resource` | 物理动作（`clone`/`restore`/`stop`/…） |
| `resource_command` | `Resource` + `Command` | 物理动作，可与 `Command.Action` 不同 |
| `gc` / `image_import` | 仅 `GC` / 仅 `Import` | 常量串 |

后果是读者必须看兄弟字段是否为 nil 才能解释 `Action`。两个消费者各自假设一种语义：`haven/gc/snapshot.go:115` 把 `Request.Action` 当公开动作读（依赖 `command` 形状下 `Action == Command.Action` 这层隐式相等），而 `haven/operation/publication.go` 一律按 `Command.Action` 读。

更具体的问题是物理动作词表没有集中声明。它散落在 `haven/machine/resource_models.go:207-330`（10 个 `operationRequest()`）以及 `haven/image/cleanup.go:119`、`haven/supply/cleanup.go:175`、`haven/gc/admission.go:44`、`haven/image/import_admission.go:39`、`haven/sandbox/fork_workflow.go:482`。`Request.kind()` 只校验形状，不校验动作；拼错或未知的物理动作会被冻结成文档，并随恢复按错误语义重放。

### 2. 公开动作词表同样未集中声明（真缺口）

`ValidateDelivery`（`publication.go:91-119`）对 `claim`/`fork_branch`/`renew`/`configure`/`pause`/`resume`/`rollback`/`release`、`fork`、`checkpoint`、`build` 设规则，但**没有 default 分支**：未登记的公开动作在成功交付时静默通过校验，返回 nil。同一份动作词表在 `haven/sandbox/command_admission.go:38-59` 又被手写一遍，两处都无交叉校验。

### 3. `Resource` 与 `Command` 的同名字段是派生副本，缺机械守卫（保留冗余，补约束）

`ResourceRequest` 的 `Image`/`Shape`/`SandboxID`/`SnapshotID` 在 `resource_command` 场景里是 `Command` 同名字段在接纳期的派生副本：冷启动 claim（`haven/sandbox/claim.go:170-180`）把 `spec.Image`/`command.Shape` 同时写进 `Resource` 与 `Command`；快照 claim（`claim.go:139-152`）把 `command.SnapshotID` 写成 `Resource.SnapshotID`。

现状是两份之间在接纳期没有任何相等约束，只在事后 `VerifyProvisionIntent`（`haven/sandbox/provision_admission.go:344-372`）用 `Resource` 对 `step.Input` 重新核验，`Command` 副本不参与该核验。派生值冻结时未校验等于其源头，是"冗余 + 事后核验"，而不是"冗余 + 存入即拒绝"。

必须注意反例：`("clone", "fork_branch")`（`haven/sandbox/fork_batch.go:98-104`）**不是**同源——`Resource.SnapshotID` 是本次捕获的产物，而 `Command` 来自 fork 命令，`SnapshotID` 为空。任何全局相等规则都会打断 fork。

### 4. 已带强校验的冗余（不动）

- `Intent` 与 `types.Command`：`types/types.go:51-67` 的 15 个字段被手写复制到 `haven/operation/command.go:13-31`（多的 `ObservedGeneration` 供宿主恢复与配置使用），由 `NewIntent`（`command.go:33`）与 `AcceptedCommand`（`identity.go:122-153`）双向转换。
- `Request.Command` 与 `Request.Submitted`：归一化视图 vs 原始提交（`identity.go:105-120`），独立参与幂等比较（`request.go:70-82`）。
- `ResourceRequest.TenantID/Key` 与 `scope_id/idem_key`：`encodeRequest`/`decodeRequest` 双向强校验（`request.go:108-158`）。
- `operations.action` 列与 `$.action`：`decodeRequest` 读时比对（`request.go:134`）。

因此"把 `Intent` 改成嵌入 `types.Command`"不是正确解：手写拷贝是**字段白名单**，保证凭据值和不属于公开契约的新字段不会静默进入冻结文档；embedding 会把它变成隐式透传。该保留拷贝，缺的是漂移守卫（阶段 A）。

## 阶段 0：调查表（先于任何代码改动）

1. 跑 `rg -n 'operation\.Request\{' -A4 -g '!*_test.go' haven/` 与 `rg -n 'NewProvisionOperationRequest' -B6 -g '!*_test.go' haven/`，逐点填写下表，覆盖全部生产者；再用 `rg -n 'operation\.Intent\{' -g '!*_test.go' haven/` 枚举宿主侧公开意图（`sandbox/lease.go` 的过期、`supply/refill.go` 的补货、`dataplane/{auto_resume,policy,binding_reconcile}.go` 的重新绑定，它们复用同一套公开动作并设置 `ObservedGeneration`），确认其动作都在公开词表内。
2. 产出三张表：物理动作 × 生产者；物理动作 × 允许置位的 `ResourceRequest` 字段；`(物理动作, 公开动作)` 组合及其是否同源。
3. 已核对的起点（供对照，不是完整表）：

| 物理动作 | 生产者 | `Resource` 字段 | 伴随公开动作 |
|---|---|---|---|
| `claim` | `claim.go:170-180` | TenantID, Key, Image, Shape | `claim`（`resource_command`） |
| `clone` | `claim.go:139-152` | TenantID, Key, SnapshotID | `claim`（`resource_command`） |
| `clone` | `fork_batch.go:98-104` | 同上 | `fork_branch`（`resource_command`，与 `SnapshotID` 不同源） |
| `clone` | `lifecycle_resume.go:102-107`、`warm_claim_workflow.go:94-99` | 同上 | 无 |
| `restore` | `lifecycle_restore.go:25`、`lifecycle_restore.go:77`、`lifecycle_rollback.go:233` | TenantID, Key, SandboxID, SnapshotID, ExpectedInstance, StopOperationID | 无 |
| `release` | `lifecycle_workflow.go:147-151` | TenantID, Key, SandboxID | 无 |
| `stop` | `lifecycle_workflow.go:140-144` | TenantID, Key, SandboxID, ExpectedInstance | 无 |
| `snapshot` | `lifecycle_workflow.go:163-167` | TenantID, Key, SandboxID, ExpectedInstance | 无 |
| `capture_cleanup` / `capture_discard` / `discard` / `snapshot_delete` | `machine/resource_models.go:279-330` | 见该文件 | 无 |
| `image_cleanup` | `image/cleanup.go:119-126` | SourceOperationID, CacheBuilder, CacheDiffID | 无 |
| `supply_cleanup` | `supply/cleanup.go:175-181` | SourceOperationID | 无 |

目前只有 `claim.go` 的两处与 `fork_batch.go` 一处产生 `resource_command`；其余资源操作走无 `Command` 的 `resource` kind（`Request.Command == nil` 不等于节点作用域：`machine/capture_admission.go:41-46` 是租户作用域的 `resource` kind）。阶段 B 的动作表不得把"有无 `Command`"与 scope 绑定。

阶段 0 的产出写进证据文件，后续阶段以它为准；表与代码不一致时先查清再改代码。

## 阶段 A：`Intent` ↔ `types.Command` 漂移守卫

性质：纯测试，无生产代码变更。

新增 `haven/operation/command_test.go`（`package operation_test`，与 `command.go` 对应）：

- JSON 键集合相等：用 `reflect` 从 `json` tag 提取键集合，断言 `Intent` 的键集合等于 `types.Command` 的键集合加 `observed_generation`。禁止写死字段名或数量。
- 全字段往返：构造每个字段都非零的 `types.Command`，经 `NewIntent` → `AcceptedCommand(Request{Command: &i})`，断言与原值相等。
- 单独覆盖 `AcceptedCommand` 的一处非逆变换：存储的 `checkpoint_delete` 发布为 `delete_checkpoint`（`identity.go:147-151`）。

通过条件：在 `types.Command` 增加字段而未更新白名单时，第一个用例必须失败并指明缺失的键。

## 阶段 B：动作词表显式化，接纳期 fail-closed

1. 集中声明落在新文件 `haven/operation/actions.go`：`resourceActionFields`（物理动作 → 拥有的 `ResourceRequest` 参数）、`commandActions`（公开动作 → 交付义务，含 `checkpoint_delete`/`delete_checkpoint` 两种拼写）、`SubmittableActions()`。
2. `encodeRequest`（`request.go:115-137`）：`validateResource` 拒绝未声明动作与越界参数，返回 `errs.ErrInvalid`。
3. `decodeRequest`（`request.go:139-170`）：同样检查，违反返回 `errs.ErrManualRecovery`；不默认、不迁移、不为旧 row 增加推断式读取。
4. `ValidateDelivery`（`publication.go:93-131`）：改为读 `commandActions` 的交付义务，未登记公开动作返回 `errs.ErrManualRecovery`，取消静默通过。
5. 交叉校验公开动作词表：`CommandAdmission.handlers()`（`sandbox/command_admission.go:39`）与 `operation.SubmittableActions()` 由 `sandbox/command_admission_test.go` 逐项比对。

验证采用既有手法（`haven/operation/request_test.go` 的 damaged-request 写法）：先 seed 合法行，再把 `request` 列整列改写为非法文档，断言读路径返回 `ErrManualRecovery`。

## 阶段 C：同源字段的接纳期约束

`resourceCommandPairs`（`actions.go:131`）声明每一个可产生的 `(物理动作, 公开动作)` 配对，`validateResourceCommand` 在 `encodeRequest` 内执行：

- `("claim","claim")`：`Resource.Image == Command.Image`、`Resource.Shape == Command.Shape`。
- `("clone","claim")`：`Resource.SnapshotID == Command.SnapshotID`。
- `("clone","fork_branch")`：配对存在但比较函数为 nil，注释写明理由（分支快照是本次捕获的产物）。
- 未声明的配对在接纳时拒绝。

`decodeRequest` 不新增同源检查：写入已拒绝，读取侧只维持阶段 B 的自洽性校验。

## 阶段 D：文档与索引

- `haven/operation/README.md`：补“一个 `Action`、两套词表”一节，给出 kind → `Action` 语义矩阵、`Resource`/`Command` 的读取者边界，以及同源约束清单。
- `docs/durable-workflows.md`：若阶段 B 的新增接纳期拒绝条件影响 step 状态机或恢复路由，同步更新。
- `plans/README.md`：登记本计划状态。

## 非目标

- 不把 `Intent` 改为嵌入 `types.Command`（阶段 A 已用测试替代）。
- 不合并 `ResourceRequest` 与 `Intent` 的重合字段，不改变两层的读取归属。
- 不重命名 `operations.action` 列或 `$.action` 键。重命名只在阶段 B 的表落地后、歧义仍存时单独提案，代价是 baseline 迁移、sqlc 重新生成和全部 `ResourceFor(...)` 调用点的字面量更新。
- 不改 schema、不改 HTTP 契约、不改 Loom/guest；不为既有非法 row 增加迁移或兼容读取路径。

## 验证

- 每阶段在默认 dev shell 内：`just test`（全部模块 + Rust）；改 SQL 时先 `just generate-sql && just check-sql`（本计划未改 SQL）。
- 定向（路径相对 haven 模块）：`GOWORK=off go -C haven vet ./...` 与 `GOWORK=off go -C haven test ./... -p=1 -count=1 -timeout=120s`。
- 阶段 B、C 额外跑 `just integration`（跨服务工作流受接纳期拒绝条件影响）。
- 缺 `mkfs.erofs`、非 root 等导致的 SKIP 不记为通过；required-native 缺项沿用计划索引跟踪。
- 证据记入 `plans/evidence/031-request-action-tables.md`：实际命令、阶段 0 三张表、失败与跳过的具体测试对象。

## 实施结果

- 新增 `haven/operation/actions.go`（词表与校验）、`haven/operation/command_test.go`（白名单漂移与往返）、`haven/operation/actions_test.go`（接纳拒绝、fork 分支豁免、损坏文档与交付动作的读路径）、`haven/sandbox/command_admission_test.go`（分发表覆盖）。
- `request.go` 在接纳与读取两侧接入 `validateResource`/`validateCommands`；`validateResourceCommand` 只在接纳侧执行。
- `publication.go` 的 `ValidateDelivery` 改为读取 `commandActions` 的交付义务。
- `sandbox/command_admission.go` 的 `switch` 换成 `handlers()` 表，`Submit` 只做能力范围检查与查表。
- `haven/operation/README.md` 补请求词表与白名单契约；`docs/durable-workflows.md` 无需修改（本计划不改 step 形状与恢复路由）。
- 验证：`go vet ./...` 无输出；`go test ./...` 除 `image` 两条既有原生缺项（eUID 0 / `security.capability`）外全部通过；`just integration` 7 项通过、0 跳过。

## 风险

- 阶段 B 的 fail-closed 会拒绝当前合法但未登记的生产者，因此阶段 0 的表必须覆盖 15 处 `Request{` 字面量（`haven/internal/**` 的夹具除外）与全部 `NewProvisionOperationRequest` 调用点；漏项会在测试里表现为接纳失败，而不是静默漂移。
- 违反新规则的既有 row 会让启动核验 `ValidateHistory`（`publication.go:171-207`，逐行 `decodeRequest`）报 `ErrManualRecovery` 而非重放。这是有意的：未知请求形态应当交人工核验，而不是按猜测的动作语义恢复。
- 各阶段可独立回退：A 是纯测试；B、C 各自集中在 `encodeRequest`/`decodeRequest`/`ValidateDelivery` 三处函数。
- 实施期间 `haven/operation/committer.go` 已被同批重构改名为 `finalizer.go`，`RecordAdmission` 现位于 `finalizer.go:119`；本计划的引用已按当前树更新。

## 待决策

1. 阶段 B 是否连带把 `Request.Action` 的字段名改为能区分语义的名字（例如物理动作单独成字段）。该项决定本计划是否扩大为一次请求文档重整；建议先用词表 + 文档消除歧义，观察是否仍有实际误读。
2. 公开动作集的所有权：放在 `operation`（文档与交付校验所在层）还是 `sandbox`（分发表所在层）。建议放 `operation`，由分发表反向校验。
