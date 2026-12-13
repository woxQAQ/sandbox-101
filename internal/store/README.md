# `internal/store` 契约

`internal/store` 是零 SQLite 驱动依赖的顶层持久化契约包（`DBTX`、`TransactionalDB`、`Handle`、`WithReadTx`、`WithWriteTx`、`WithWriteTxIf`、`ErrWriteTxRequired`、JSON 编解码）；具体驱动与节点私有存储按职责隔离在子包中：

- **`internal/store/sqlite`**（适配器）+ **`internal/store/storetest`**（契约测试套件）：独占单宿主状态目录（`0700`）、`writer.lock`（`flock` 排他锁）与 `silo.db`（WAL、`synchronous=FULL`、`foreign_keys=ON`），经 `internal/migration` 初始化建表或校验已有库身份，并通过 `Database.WriteTx` 单写者互斥锁串行化全部业务写事务，另提供 `ExportDatabase`（`VACUUM INTO`）、`OpenReadOnly` 与 `CreateWriterLock` 原语。
- **`internal/store/backup`**：封装离线元数据备份与恢复（仅导出 `silo.db` 与 `credentials/sandboxes/`，通过回调由组合根注入业务凭据一致性校验）。
- **`internal/store/credential`**：负责 `<StateDir>/credentials/` 私有文件存储原语（`0700`/`0600`/`O_NOFOLLOW`/原子写）以及 `sandboxes/`、`secrets/` 命名空间管理；PKI 策略归属 `internal/egress/proxy`，Preview 双密钥归属 `internal/dataplane`。
- **`internal/store/snapshot`**：负责 `snapshots/snap-*` 原子落盘、manifest 身份校验与进程内读者钉扎（`Pin`/`Pinned`）。
