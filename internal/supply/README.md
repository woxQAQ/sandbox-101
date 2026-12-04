# Supply 构建与供给责任

Supply 拥有 golden snapshot 构建、warm refill、warm claim、pool publication、失败保留和独立 cleanup。没有模板注册表：冷启动与 build 以 image digest + shape 为来源，克隆、fork 与预热以已发布 snapshot id 为来源。可领取的 warm 成员只在进程内队列中，持久归属由 refill step、`link:clone` 子步骤（携带 VM 身份）、仍为 `provisioning` 的 pool sandbox、缺失的 `warm_claim` anchor 与已接纳的 `supply_cleanup` 共同推导；匹配键是 `(tenant_id, snapshot_id)`。重启时未领取的已知成员走可信清理，未知成员保留预算；`sandbox.ProvisionSpec` 与 `PoolReservation` 是冻结的调用方文档。

`AdmitBuild` 校验 image 引用与宿主 config，冻结 build slot/D/D+M 后由 provisioning child 执行；`publishBuild` 要求原 capture 已成功、scratch 已实际退休，再把 snapshot 标为租户可引用，写入终态结果（snapshot/checkpoint id）。warmup 在 guest Exec 前持久化 intent；`warmup_inflight` 的未知结果保留资源。build 失败保留原 step 与资源责任，不替换任何既有发布。

`AdmitRefill` 只接受已发布 snapshot，并要求部署配置存在对应 `(tenant, snapshot)` 目标；目标计数由 `SupplyOptions.WarmTargets` 提供，`RefillReady` 以同一列表补池。refill 依据原零 slot 预算、generation、instance 与 link 交接 warm/image 责任。`SupplyAdmission` 在资源调用者事务中写 parent、supply step、image holder 和 child link，不自行提交或派发。

`sandbox.BareTarget` 携带新 allocation 的 sandbox ID、budget 和父意图。refill 还通过 `BareTarget.PublishedSnapshot` 传入预检的快照来源，build 将该字段留空。`*sandbox.Provisioner` 的 `AdmitBare` 沿用原 admission 事务与连续 VM guard，并在接纳 refill clone 的事务内复核快照仍向该租户发布、当前来源与预检记录一致。此入口不接受 activation credentials、已交付的 sandbox 或已有 slot。`sandbox.ProvisionRequest` 携带类型化请求、冻结 spec 和预检的 image manifest。coordinator 在 tenant/key 作用域内按原参数判断重放。sandbox 当前归属通过调用方事务直接调用 `sandbox.LoadSandbox` 与 `sandbox.SettingsCount` 核验。

`WarmClaims` 负责从就绪 warm pool 原子领取成员并推进 warm activation、warm release 与 golden snapshot fallback；`PoolCustody` 实现 `sandbox.WarmPoolCustody`，在调用方事务内完成 activation/release/supersession/slot budget 的池责任核验与交接。`PoolSnapshotUsers` 供快照删除查询未领取的池引用。

`SupplyCleanup` 使用独立 node-scoped 意图，冻结原 source、warm 成员、失败 capture 列表及已有 release receipt。对于失败的 refill，接纳时核对 `supply` step 登记的 cleanup ID、sandbox ID 和输入摘要。`Guest.Info` 失败前已完成的 clone 仍有原实例证明，可沿 release 子操作回收。它先完成所需的 stop、capture discard 和 VM 回收。核验子操作 receipt 后，完成事务按原证明销账，并解除 collector 的 warm/image/fence 责任。核验或完成事务失败时保留责任，重放沿用已提交的 receipt。

`ResourceUsage` 使用调用方的 DBTX 读取 warm 与 VM 责任；`unclaimed_warm_members` 视图定义仍属池的成员。领取、补池计数、重启清理与 GC 从同一关系选择 refill。`ObsoleteWarmCandidates` 在一个读事务内按 refill 顺序核对当前目标、快照发布和成员身份。`LoadPoolReservation` 从 refill step、clone link 与 claim/cleanup 状态重建冻结身份并派生状态；`VerifyReadyWarm` 核对原发布、generation、实例与费用；`SelectWarm` 只读比对待领取成员，交接由 `warm_claim` anchor 与 slot 赋值完成，`RequireWarmRetired` 以推导计数为零作为证明。

refill 在提交 clone 的实例证明后，按当前 `(tenant, snapshot)` 的发布状态和目标余量入队。重启前已接纳的 clone 继续执行原步骤，最多只有当前目标数量的未领取实例进入新队列。

启动和普通维护都会核对持久归属与当前队列。上一个进程留下的 ready 成员、超过目标的 clone、来源已取消发布的成员都按 `warm-restart:<refill ID>` 接纳清理。refill 在 clone 后失败时，原 supply step 上的 cleanup 记录固定 sandbox 与 input hash。目标移除或来源下架后，即使再次重启，维护也能从这条记录找到原 clone。每个成员独立核验，证明损坏的成员保留 VM 和费用，其他成员、工作流与租约继续推进。关闭后台 GC 时也执行这些维护。

supply/supply_cleanup 的 payload、推进、cleanup 与 backoff 查询均来自本包私有 SQL；StepKey 和 cleanup ID namespace 区分持久记录的归属。最终验证与环境缺项见 [计划](../../plans/027-haven-capability-boundaries.md)。
