# `internal/sandbox` 契约

`internal/sandbox` 是 Silo 的资源中心控制面，直接拥有 `sandboxes`、`vms`、`snapshots` 与 `idempotency_keys` 持久化表，并通过窄接口驱动 `hosttypes.Backend`、`guest.Agent` 与 `egress`。

- **生命周期**：`Claim(image, shape)` 的三级供给 `warm → golden clone → cold`、`Claim(template_id)` / `Claim(checkpoint_id)`、pause / resume、template 构建与删除、checkpoint 发布与删除、单/多分支 fork、configure（`fenced=1` 阻断数据面直到成功清除）、renew（递增 `config_revision`）、release 与过期 lease 收割。`gold-*` 没有对外操作面：`MaintainWarmPool` 按 `warm-targets` 的存在自动构建与退役，租户视图与本地管理入口都不可见。
- **快照语义**：`snapshots.kind` 区分 `golden`/`template`/`checkpoint`；ID 前缀 `gold-`/`tpl-`/`ckpt-` 与 `kind` 在 manifest 加载与发布时交叉校验。回退通过不可变的 `Checkpoint → Claim/Fork → Release` 完成，不存在原地 rollback。
- **资源隔离与恢复**：每次 `resume` 与 clone/fork 领取分配新 `vms` 行并将旧 VM 标记 `deleting`；在途快照读取由进程内 `SnapshotPins` 保护；异常对象标记 `quarantined` 隔离而不阻断其他租户。
- **对账与清理**：向 `application.Reconciler` 与 `gc` 提供启动对账（接管存活 VM、标记崩溃残留为 `deleting`）与幂等清理原语。
