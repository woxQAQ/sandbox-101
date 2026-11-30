# Supply 构建与供给责任

Supply 拥有 golden snapshot 构建、warm refill、pool publication、失败保留和独立 cleanup。没有模板注册表：冷启动与 build 以 image digest + shape 为来源，克隆、fork 与预热以已发布 snapshot id 为来源。可领取的 warm 成员只在进程内队列中，持久归属由 refill step、`link:clone` 子步骤（携带 VM 身份）、仍为 `provisioning` 的 pool sandbox、缺失的 `warm_claim` anchor 与已接纳的 `supply_cleanup` 共同推导；匹配键是 `(tenant_id, snapshot_id)`。重启时未领取的已知成员走可信清理，未知成员保留预算；`ProvisionSpec` 与 `PoolReservation` 是冻结的调用方文档。

`AdmitBuild` 校验 image 引用与宿主 config，冻结 build slot/D/D+M 后由 provisioning child 执行；`publishBuild` 要求原 capture 已成功、scratch 已实际退休，再把 snapshot 标为租户可引用，写入终态结果（snapshot/checkpoint id）。warmup 在 guest Exec 前持久化 intent；`warmup_inflight` 的未知结果保留资源。build 失败保留原 step 与资源责任，不替换任何既有发布。

`AdmitRefill` 只接受已发布 snapshot，并要求部署配置存在对应 `(tenant, snapshot)` 目标；目标计数由 `SupplyOptions.WarmTargets` 提供，`RefillReady` 以同一列表补池。refill 依据原零 slot 预算、generation、instance 与 link 交接 warm/image 责任。`SupplyAdmission` 在资源调用者事务中写 parent、supply step、image holder 和 child link，不自行提交或派发。

`BareTarget` 仅携带新 allocation 的 sandbox ID、budget 和父意图，不允许 activation credentials、复用 delivered sandbox 或已有 slot。`BareProvisioner` 由 provisioning coordinator 提供，沿用原 admission 事务与连续 VM guard。`ProvisionRequest` 携带已接纳的类型化请求、冻结 spec 和预检 image/restore 来源；coordinator 在 tenant/key 作用域内按原参数判断重放。sandbox 当前归属通过调用方事务中的只读端口核验。

`SupplyCleanup` 使用独立 node-scoped 意图，冻结原 source、warm 成员、失败 capture 列表及已有 release receipt。它先完成 stop、capture discard 和 VM 回收，最后在原事务解除 collector 自己的 warm/image/fence；未知及完成写失败保留这些责任，重放使用原子操作 receipt。

`ResourceUsage` 使用调用方的 DBTX 读取 warm 与 VM 责任；`ObsoleteWarmCandidates` 接收 GC 的 DBTX 与当前目标列表，按发布顺序返回已取消发布或超出配置的 warm 成员。`LoadPoolReservation` 从 refill step、clone link 与 claim/cleanup 状态重建冻结身份并派生状态；`VerifyReadyWarm` 核对原发布、generation、实例与费用；`SelectWarm` 只读比对待领取成员，交接由 `warm_claim` anchor 与 slot 赋值完成，`RequireWarmRetired` 以推导计数为零作为证明。

supply/supply_cleanup 的 payload、推进、cleanup 与 backoff 查询均来自本包私有 SQL；StepKey 和 cleanup ID namespace 区分持久记录的归属。最终验证与环境缺项见 [计划](../../plans/027-haven-capability-boundaries.md)。
