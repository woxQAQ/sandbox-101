# 持久工作流编程模型

Haven 内任何把 SQLite 状态与宿主外部效果（VM 进程、nft 规则、镜像文件、guest RPC）混在一个操作里的代码，都按本文的模型编写。本文只维护模型本身；各资源的阶段矩阵、策略格式与效果清单在其专项契约维护（[Engine 集成](engine-integration.md)、[网络策略](network-policy.md)、[镜像物化](image-materialization.md)）。

## 总序

每个工作流按固定顺序推进：**持久意图 → 外部效果 → 核验 → 原子责任交接**。

1. **持久意图先行**。admission 事务冻结输入并取 digest；operation 的请求、幂等身份与已提交终态此后不可变。效果代码假定任意两条语句之间可能崩溃。
2. **外部效果幂等**。经 Loom 的每个效果可安全重发；重放是恢复的默认路径，不是特例。不具备幂等性的效果不得进入工作流。
3. **核验后入账**。效果完成后必须经 receipt / Verify / Inspect 取得可信证明才推进持久状态。查询失败保留未知（`ErrUnknown`），unknown 不是 absence，当前状态不补造历史 witness。
4. **交接原子化**。责任移交发生在继任者的同一事务内，或由 `RetireXxxIn` 风格的函数显式加入调用者事务。SQL 拒写、零行写入、COMMIT 失败都保留原责任，不宣称半完成。

## Step 状态机

工作流的持久单元是 step，以 `(operationID, stepKey)` 定位。一个 operation 可挂多个 step（业务主 step、activation、退役等），共享 operation 的终态与结果交付。

- **冻结与重验**：输入在写入时编码取 digest；每次 Load 重验 hash、action、candidate、witness 与关联历史。校验失败是明确拒绝，不增加推断式兼容路径。
- **CAS 转移**：状态为 `status`（pending/running/succeeded/failed）× `phase`（业务子状态）。转移携带 previous status+phase 并要求恰好一行命中（`RequireOne`）；并发推进以冲突报错，绝不覆盖。
- **Resume 形状**：load → 按资源取 `KeyedLocks` → 重新 load → 从当前 phase 续跑。每个 phase 幂等，续跑与首跑共用同一代码路径。
- **faultPoint**：每个提交边界设崩溃注入点，测试从每个注入点重启验证续跑。

## 身份是代际

实例相关副作用的身份是 candidate（VM）+ instance witness（代际）+ 输入 hash 三元组。恢复与回调不按 VM ID 选择"当前"继任者；过期证明动不了新实例，缺失证明走人工恢复。

## 责任登记

可能遗留外部效果的步骤在 armed 时同事务登记 cleanup 行。退役状态机只有三种终态：

```mermaid
stateDiagram-v2
    [*] --> armed: 登记（意图事务内）
    armed --> pending: 执行者重验后接管
    pending --> complete: 效果核验通过，原子销账
    armed --> replaced: 继任者同事务接管（记 RetiredBy）
    armed --> reclaimed: 资源整体回收时按已知代际批量了结
```

pending 的 cleanup 是该资源的准入闸门：任何要在同一资源上推进的新工作先查 cleanup 计数，非零即 `ErrInterrupted` 拒绝。因此恢复路径必须**先清偿退役债、再续跑主流程**——调度入口的路由顺序编码这一优先级，不是可选的整洁性。

## 恢复调度

- **唯一依据**是库中未终结的 step（`ListIDsWithUnfinishedSteps` / `ListDueIDsWithUnfinishedSteps`）；资源目录、进程状态和内存都不构成恢复依据。
- **入口**有两处：服务开放前的 `ResumePending`（立即派发，跳过退避），以及每个维护周期的 `RunOnce`（按 `next_retry_at` 遵守指数退避）。`Dispatch` 通过共享 `internal/workflow.Dispatcher` 派发：`Workers.Start` 按 operation ID 去重，以单调 `seq` 防止旧完成回调误删重试中的新 worker，并为等待方提供按 operation 隔离的 `Notify(id)` 通道。失败步骤经 `RecordRetryBackoff` 递增 `attempts` 并记录退避时间；步骤状态转移时原子递增 `version` 并重置 `attempts=0` 与 `next_retry_at=''`。
- 未完成的 fork 分支由父组核验整批后派发。启动和周期扫描按冻结的 `fork_branch` 命令与原分支链接识别这些子 operation；独立调度只可接续其已进入 pending 的 direct retirement。启动的只读校验还从未完成分支核对原父组和链接，缺失时保留现场并报告人工恢复。
- **统一 Step Registry 契约**：`internal/application/step_registry.go` 中的 `canonicalStepSpecs` 同时声明每个 canonical step key 的只读启动校验（`storeValidation()`）与运行时恢复入口（`Reconciler.route`），并按优先级先清偿 `direct_retirement` 再派发主步骤、资源步骤（`release`/`provisioning`）和独立激活步骤；遇到未注册或未处理的未终结步骤时显式返回 `ErrManualRecovery`，不静默回落。
- **manual recovery store**（人工恢复/回滚过的库）拒绝一切 resume 与 dispatch。

## 错误语义

| sentinel | 语义 | 工作流义务 |
|---|---|---|
| `ErrInterrupted` | 活跃依赖占用（如 pending cleanup） | 保留意图原样返回，不标失败 |
| 普通错误 | 本次推进失败 | deferred 失败处理标 failed，**保留**资源责任并在所属 step 登记 cleanup 状态 |
| `ErrUnknown` | 效果结果未知 | 保持 pending，等重试核验 |
| `ErrConflict` | 被取代或与当前状态冲突 | 放弃推进，由取代者负责 |
| `ErrManualRecovery` | 缺证明、旧 schema、身份不符 | 明确拒绝，人工恢复 |

错误文本不授权重放、absence 或回收；sentinel 只经 `errors.Is` 分支。详见 [Engine 集成 · 错误边界](engine-integration.md#错误边界)。

## 新工作流检查清单

1. admission 事务冻结输入，digest 在每次 Load 重验；终态不可变。
2. 每个外部效果幂等，效果后有核验；效果代码假定语句间可崩溃。
3. 遗留外部效果的步骤在 armed 同事务登记 cleanup，三种终态路径各有归属。
4. 所有转移 CAS + `RequireOne`；续跑与首跑同路径。
5. 在 `internal/application/step_registry.go` 的 `canonicalStepSpecs` 中同时登记 `validate` 证明校验与 `resume` 恢复入口；手写方法注释说明 `(handled, err)` 契约。
6. 明确该资源由哪把 `workflow.KeyedLocks` 串行，写路径统一经 `store.Database.WriteTx` / `store.WithWriteTx`（严禁裸事务绕过封装写锁）。
7. 每个提交边界有 faultPoint；测试从每个注入点崩溃重启并断言续跑结果。
