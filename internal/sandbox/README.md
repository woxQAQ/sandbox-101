# Sandbox 业务责任

业务 HTTP、令牌、SDK 与配额责任见 [Sandbox API 契约](../../docs/sandbox-api.md)。

sandbox 通过 `sandbox.System`（`NewSystem` + `AttachSupply`）统一装配 claim/configuration、credentials、activation、生命周期、公开 checkpoint 入口、fork、业务投递（`OperationViews` / `ProjectOperation`）与 provisioning coordinator。底层物理 VM/快照原语位于 `internal/machine`，golden 构建与 warm pool/warm claim 位于 `internal/supply`。`CommandAdmission` 在分派前校验 sandbox token 的目标与动作，HTTP 和进程内提交共用这项检查。build 和 refill 的接纳由 `supply.Supply` 执行。

## 证明与原子交接

`lifecycleAdmission` 在资源调用者事务中核验当前 sandbox/settings/fence 与冻结父意图，写入 parent、credential、step、fence、source lease、上层责任和 child link。它不提交、不派发效果，也不另取 workflow lock。release/stop/capture-discard 的 history reader 仍检查原 lifecycle、hash、source、child link 和 fence；当前状态不能替代缺失历史。

`Provisioner` 与 `provisioningExec` 位于本包内，直接协同 `Activations` 在同一 VM 生命周期护栏下完成资源步骤重读、物理推进与激活；独立激活由 `Activations.Resume` 进入来源 VM 生命周期并核对当前激活与所持 VM 一致。进程内 egress 绑定指纹由 `Activations` 独占维护，数据面连接撤权经窄接口 `ConnectionRevoker` 委托给 `dataplane.Connections`。

## 生命周期

pause 分别保留 capture publication、sleep 引用/费用与 VM deletion receipt。只有原回收证明和冻结 slot 目的地一致才能完成 paused。resume 失败经原补偿恢复 paused，保留 sleep snapshot；rollback 固定 checkpoint 来源，通过原子链接续接 stop、raw cleanup、restore 和 activation。

renew 使用原 owner、deadline 与 fence。reaper 完整读取租约候选后，提交带 observed deadline 的普通生命周期命令；后续续期能阻断旧回收意图。未知、损坏或 SQL 失败保留资源与费用。

接纳使用快照的子操作时，在写入子 operation、VM 和费用的事务中核对快照使用资格。公开 claim 和 refill 按租户核对 publication。fork 分支、warm fallback 和 rollback restore 按原 snapshot、父 operation 和 step key 核对仍有效的 source lease。暂停后 resume 核对原 Sandbox 仍持有同一 sleep snapshot，并核对冻结的目标身份与 slot。取消公开发布后，已接纳工作流仍能凭原责任推进。

fork 先提交全部目标、slot 与 forecast，再在一个分配事务中接纳所有 branch。加载已分配批次时，按提交顺序核对每个目标 Sandbox、分支角色、clone 请求、operation 和候选 VM，整批核验通过后派发。零分支补偿核对整笔 forecast 和未分配目标，已分配批次的补偿核对每个原分支的 discard/release receipt。父操作从原 branch publication 交付终态。

warm claim 从进程内队列原子选择 ready 成员、接管 slot、settings 与 activation；fallback 保留原 snapshot、零 slot 出生证明与失败 activation。Supply 的 pool 写入和 sandbox 的 slot/归属写入使用同一事务，原 CAS/RequireOne 条件保持。

## 命令、secret 与投递

`workflow.RetryIdentity` 核验调用者权限，比较冻结的角色与提交参数。`Credentials` 用例受 `AdmissionGate` 与 `Lifetime` 保护并强制每租户版本数上限，将 `{Value, Hosts, Header, Placeholder}` 整体冻结进 `store.CredentialStore`。`AdmissionPolicy` 验证纯字符串 `Env`、policy 与 TTL，从引用的 `CredentialsVersion` 派生非敏感注入描述符（拒绝与 `Env` 键冲突）；SQLite 中的命令与 settings 只记录 guest 可见值、凭据版本标识与派生描述符，激活与重绑时再从节点私有凭据存储解析真值。

`ProjectOperation` 在工作流提交事务内冻结终态交付视图；`OperationViews.Get` 按调用者权限在一个快照中读取 operation 状态与冻结结果，并在读取时从只读凭据存储取回 sandbox token。DirectBindings 核验业务设置和原 activation，再借 machine 执行物理 policy；回收闭包固定原实例与原 operation。配置失败和持久完成失败继续保留 fence，不能误撤后继实例。

## 持久访问

用例直接消费本包私有 dbgen。LoadSandbox/LoadSettings/LoadOwnedCheckpoint 保留原解码和身份检查；CapabilityLookup 只实现授权的历史/活动 capability 查找。RenewActivityLease 在数据面的连续 configuration guard 内比较原 settings bytes 更新 deadline 并提交续租事务。业务 step、cleanup 的 SQL 谓词、SET 列、RequireOne 与原事务顺序保持。
