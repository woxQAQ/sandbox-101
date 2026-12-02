# Machine 资源责任

machine 收拢 VM generation、canonical snapshot、source lease/backing 和物理网络 policy，因为这些资源的原始证明相互引用。sandbox 的业务身份、设置、activation 和公开 checkpoint 入口仍由 sandbox 负责。

本包拥有冻结资源/capture 模型、历史证明、snapshot 删除、物理 policy、capture/stop/discard/release 执行，以及 provision/restore 的物理推进。VM/snapshot 与资源 step/cleanup 行族使用本包私有 sqlc。业务 admission 与 provisioning coordinator 属于 sandbox，供给用例属于 supply。VMState/SnapshotState 已删除；跨能力仅暴露 ownership/history、publication roots、资源接纳与退休所需的语义入口。

## 证明与事务

跨表读取的独立入口在共享数据库上开短读事务。已有事务的工作流直接调用接收 `*sql.Tx` 的读取实现，例如 `LoadSnapshotSourceForRestoreInTx`，由工作流提交或回滚。必需写入保留 RequireOne、原 SQL 谓词和 SET 列。NULL current owner 仍以 `Owned=false` 表达，不能仅凭空字符串推断。query/scan 失败保留未知与责任，不能从当前 VM 补造历史 instance/version。

- `Current` 是可变行。`VMRecord`、原 instance、原 version、resource step 和返回 witness 必须相互匹配。
- `VerifyInstance` 核对原 VM、generation operation、instance、资源和启动观测摘要。`VerifyVersion` 按原 operation 读取 `resource_versions`，核对原资源步骤、资源摘要和记录的 disk identity。release 在当前 VM 上取得的执行权与 generation 的出生归属分别保存。
- `SnapshotRecord`、`Manifest`、`Source` 保留原字段顺序、JSON tags 和 nil。`Source` 记录 capture operation/hash 与 publication inode，不以当前目录替代历史来源。
- `SnapshotProofs` 分开核验历史 publication 与当前恢复兼容性；删除旧 snapshot 不额外要求它兼容当前 runtime。
- `ResourceProofs` 核对 ancestry、原费用与 holder、restore 材料及 backing/lease。`quota.Holder` 将责任类型与 ID 一起传递，避免跨 generation 核验时拆散目的地身份；不改变持久费用/引用结构。`Snapshots()` 返回同一历史核验器，不创建新的 authority。

`AvailableNetworkSlot` 在原 admission 事务中选择物理地址 slot；`AdmitCandidate` 按原顺序写入候选、instance、version。`ProvisionIntent` 整体传递原 operation/action、expected instance 与资源输入；`RestoreGenerationClaim` 从同一个 VMRecord 导出 VM key 和资源摘要，条件写入核对原 stopped instance。`RetainGenerationIntent` 只写后两项，restore 仍先 claim stopped VM，再更新 sandbox 归属，最后调用它。这些入口都不提交、不获取 workflow lock。VM 完成、停止、ownership 转换和 generation 退休直接使用本包生成查询；retained instance/version 也由 release proof 直接读取，不再复制为额外行类型。

`ResourceAdmission` 传递子操作、kind、候选资源与类型化请求。`ChildOperationParent` 标识父 operation、role 与 expected instance。父步骤的输入摘要固定子 operation ID、kind、候选资源及当时的子请求摘要。链接与子接纳在原事务内一同提交。读取时在同一快照中沿 `resource_links` 找到子操作，按其接纳参数核对父步骤保留的证明。

`ownership.SandboxBirth`、`ownership.SandboxRecord`、`ownership.StepInputRef` 是 sandbox、machine 和 supply 共享的冻结值。resource/capture 的递归输入继续引用原完整归属内容，未复制或删减模型。

## Snapshot 与 generation 退休

snapshots 退休行保留 owner 与 capture 身份。单独的目录行、计数或 `Backing` 不授予回收权；必须核对原 capture、publication inode、manifest、物理删除 receipt 和全部引用。

snapshot publication、删除、source lease/backing 转换与内部计数直接消费私有生成查询。`admitCapturePublication` 在调用方事务内先写 catalog，再写永久 capture owner。发布时固定 manifest 和记录的摘要。读取时沿原 capture 重建 manifest，包括镜像、配置和文件摘要。删除时核对原 publication、published/deleting 状态及物理删除证明。`SnapshotRootsInTx` 在 GC 的读事务内重建 catalog 记录，GC 在同一事务内核对 fork 的原 capture、source lease 和代际 backing，并在接纳删除的事务内复核回收资格。

source lease 固定 snapshot/operation/step 三元组。只有恢复材料证明完成后才接管 backing，step 推进仍保留原 running 条件。generation 退休按原顺序解除 backing/lease、尝试 snapshot 退责，再删除原 version/instance；restore 复制峰值随 `operation_steps.host_*` 留在该代上，代际行删除即不再计入宿主预算，无需显式释放。它们使用同一事务；查询失败继续保留费用。

`SnapshotDeletion` 保留原接纳、冻结 intent、物理核验、精确删除与原子退责。snapshots 行的 `record_hash` 固定捕获完成时 SnapshotRecord 的摘要，`published` 只表达租户是否可引用；checkpoint 没有独立绑定行，删除只取消发布，物理删除仍按用户与 inode 证明推进。

失败 capture 的 discard 分开核验两个责任边界：接纳前要求原 failed capture 仍持有 blocked cleanup、未设置删除标记及 engine_dependency 费用；执行期要求原 discard 已取得 stopped VM owner、transferred cleanup、删除标记与 cleanup 费用，并核对原 child link 和未提交终态的 discard 身份；discard 结果独立解码，缺失 sandbox/VM/snapshot 字段不能继承原失败结果的值。两者共享不随阶段变化的失败、stop、generation、sandbox 与 snapshot 历史；不使用 `admitting` 模式开关，也不接受另一阶段的责任作为替代。成功 capture 的 raw cleanup 使用 `CaptureCleanupTarget` 显式核对 VM、instance 和原 cleanup 状态，publication 成功本身不退休 raw 责任。

## 物理 policy 与业务绑定

`DirectPolicies` 拥有物理 policy 核验和回收，`sandbox.DirectBindings` 校验当前业务配置、原 activation 与绑定实例。回收闭包固定原 retirement operation；不得因当前 VM 换代而撤销后继实例。

`ActivationProofs` 是 machine 声明的只读端口。`sandbox.ActivationProofs` 不捕获 App/runtime/store 实例，先执行完整原 loader 的 hash/key/action/JSON 核验，再返回原资源关联。DBTX 本身含写方法，因此只读是实现约束，不能声称由接口静态保证。缺 reader 明确拒绝。

`network_policies` 保存实例、安装操作、策略摘要和对应的 `direct_retirement` 步骤。历史退役先核对原 activation 与 generation 的资源操作、输入摘要和实例，再按原归属删除。

## 运行编排与交接

`VMReclamation` 负责回收 VM 资源并核验配额责任的交接。`Release` 使用成功建立的 VM generation 证明，`Discard` 使用已失败的 provisioning operation 和当时固定的候选实例。两条路径共享同一把 VM 生命周期锁，各自从原有的持久步骤恢复。

`Provisioning.Resume` 负责进入 VM 生命周期，锁内重读冻结步骤并核对候选和输入 hash。物理推进成功或重放已成功的 generation 时，在同一临界区内调用 sandbox 的激活回调。原 admission guard、Lifetime、Workers、故障点继续共用。

`SandboxOwnershipReader`、`StopOwnershipReader`、`CaptureDiscardOwnershipReader`、`VMReclamationOwnershipReader` 与 `ProvisionOwnershipReader` 读取调用方事务中的当前归属和原始历史证明。stop 与 capture-discard 的 sandbox 实现仍核对原 lifecycle、child link、冻结 source 和 fence，不能以当前状态替代它们。

`VMReclamationParticipant` 与 `ProvisionParticipant` 是明确的写参与接口：sandbox 终止、instance 观测发布、activation 阻断与 resume slot 恢复发生在资源调用者的原事务中。`SandboxTermination` 按已认证 tenant 和原 sandbox 身份更新归属。参与者不能 Commit、启动 worker、执行外部效果或另取 workflow lock。必需的 reader/participant/usage 端口缺失时，接纳与恢复入口返回 ManualRecovery，保留 intent/费用且不启动 worker。适配器位于 sandbox，分别保留原历史核验与原事务写入。

`ReleaseParentAuthority` 只选择原父意图的 quota destination；返回的 selected 区分实际选择与保持源输入。nil 父 admission 保留原语义，release 的错误及查询顺序不变。`supply.ResourceUsage` 使用同一查询视图读取 pool 与 VM 使用计数，machine 不导入 supply。

## 验证边界

现有 Service/SQLite 场景覆盖历史 owner 改写、缺失记录、ABORT/IGNORE 原子交接、backing 最后退责和 direct binding。迁移证据见 [027 实施清单](../../plans/evidence/027-capability-map.md)。guest 镜像启动、宿主策略与 Haven 生命周期各有独立的[测试入口](../../scripts/README.md)。
