# `internal/sandbox` 契约

`internal/sandbox` 是 Silo 的资源中心控制面，直接拥有 `sandboxes`、`vms`、`snapshots`、`templates`、`checkpoints`、`boot_caches` 与 `idempotency_keys` 持久化表及锁层级 `Locks`，并通过顶层契约 `internal/host`、`internal/egress` 和消费端窄接口驱动宿主与出网效果。

- **生命周期**：`Claim(image, shape)` 依次尝试 warm、BootCache clone、cold。`Claim(template_id)` 可领取对应的暖 VM 或克隆模板。`ClaimCheckpoint(id)` 和 Fork 只走克隆。`MaintainWarmPool` 独占缓存构建，按目标、兼容性和磁盘校验结果退役失效缓存及其未领取 VM。
- **快照语义**：Template、Checkpoint、BootCache 和暂停中的 Sandbox 分别持有 `snapshots` 引用。`tpl-*` 和 `ckpt-*` 是业务 ID，物理捕获使用内部 `snap-*`。同一次 Pause 下可创建多个独立检查点。恢复历史状态通过 Claim 或 Fork 派生新 Sandbox。
- **资源隔离与恢复**：每次 `resume` 与 clone/fork 领取分配新 `vms` 行并将旧 VM 标记 `deleting`；在途快照读取由进程内 `SnapshotPins` 保护；异常对象标记 `quarantined` 隔离而不阻断其他租户。
- **对账与清理**：向 `application.Reconciler` 与 `gc` 提供启动对账（接管存活 VM、标记崩溃残留为 `deleting`）与幂等清理原语。
