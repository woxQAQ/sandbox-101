# `internal/sandbox` 契约

`internal/sandbox` 是 Haven 的资源中心控制面，直接拥有 `sandboxes`、`vms`、`snapshots` 与 `idempotency_keys` 持久化表，并通过窄接口驱动 `loomtypes.Backend`、`guest.Agent` 与 `egress`。

- **生命周期**：冷启动 / golden 克隆 / warm 认领、pause / resume、checkpoint / delete checkpoint、rollback、单/多分支 fork、golden build、configure（`fenced=1` 阻断数据面直到成功清除）、renew（递增 `config_revision`）、release 与过期 lease 收割。
- **资源隔离与恢复**：每次 `resume`/`rollback` 分配新 `vms` 行并将旧 VM 标记 `deleting`；在途快照读取由进程内 `SnapshotPins` 保护；异常对象标记 `quarantined` 隔离而不阻断其他租户。
- **对账与清理**：向 `application.Reconciler` 与 `gc` 提供启动对账（接管存活 VM、标记崩溃残留为 `deleting`）与幂等清理原语。
