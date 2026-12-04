# Machine 物理资源责任

`internal/machine` 收拢纯粹的底层物理资源边界：VM、VM generation、canonical snapshot、source lease/backing、物理网络 policy、child operation link 与 snapshot 删除。本包不查询 `sandboxes` 表，不导入 `internal/sandbox` 或 `internal/supply`，也不持有任何跨层回调集合（原 `SandboxCollaborator` 与 `ownership` 包已删除）。

需要与 sandbox 归属原子协同的高层工作流（provision 执行、capture、stop、discard、release、capture cleanup/discard）均位于 `internal/sandbox`，在单向无环依赖 `machine -> sandbox -> supply -> gc` 中直接调用本包的原子查询与写入原语。

## 证明与事务

跨表读取的独立入口在共享数据库上开短读事务（`store.WithReadTx`）；已有事务的工作流直接调用接收 `*sql.Tx` 的实现，例如 `LoadSnapshotSourceForRestoreInTx`，由调用方提交或回滚。必需写入保留 `RequireOne`、原 SQL 谓词和 SET 列。NULL current owner 仍以 `Owned=false` 表达，不能仅凭空字符串推断。query/scan 失败保留未知与责任，不能从当前 VM 补造历史 instance/version。

- `Current` 是可变行。`VMRecord`、原 instance、原 version、resource step 和返回 witness 必须相互匹配。
- `VerifyGenerationBase`、`VerifyInstance` 与 `VerifyVersion` 核对物理代际、实例启动观测摘要与磁盘证明，不接触 sandbox 行。
- `CaptureInput.Owner` 以不透明 `json.RawMessage` 冻结上层归属快照，使 `CaptureStep` 与 `SnapshotProofs` 无需依赖 sandbox 类型即可完整核验历史摘要与 publication。
- `SnapshotProofs` 分开核验历史 publication 与当前恢复兼容性；删除旧 snapshot 不额外要求它兼容当前 runtime。
- `SnapshotDeletion` 通过窄函数回调 `ExternalUsers SnapshotUserCounter`（装配时注入 `supply.PoolSnapshotUsers`）核验未领取预热池引用，不导入 `internal/supply`。

## 物理 policy 与子操作

- `DirectPolicies` 拥有物理网络 policy 的核验、安装记录与退役恢复；业务绑定验证位于 `internal/sandbox.DirectBindings`。
- `ChildOperations` 维护 `operation_steps` 上的 `resource_link` 行与冻结子操作证明。

## 验证边界

现有 Service/SQLite 场景覆盖历史 owner 改写、缺失记录、ABORT/IGNORE 原子交接、backing 最后退责与 snapshot 删除。guest 镜像启动、宿主策略与 Haven 生命周期各有独立的[测试入口](../../scripts/README.md)。
