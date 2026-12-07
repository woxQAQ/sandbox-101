# `internal/store` 契约

`internal/store` 独占单宿主状态目录（`0700`）、`writer.lock`（`flock` 排他锁）、`silo.db`（WAL、`synchronous=FULL`、`foreign_keys=ON`）以及私有凭据目录 `credentials/`。

- **打开校验**：核对目录权限 `0700`、非 symlink、排他 `flock`，并经 `internal/migration` 初始化建表或校验已有库的 `PRAGMA application_id` / `user_version`；开发阶段 `user_version` 固定为 0，表结构维护在 `internal/migration/000000_baseline.up.sql`。
- **写串行化与快照原语**：所有业务写事务统一经 `Database.WriteTx` / `store.WithWriteTx` 持有单写者互斥锁，外部包不直接绕过写锁执行写 SQL；另提供 `ExportDatabase`（在单写者互斥锁下执行 `VACUUM INTO`）、`OpenReadOnly` 与 `CreateWriterLock` 供上层离线备份与恢复编排使用。本包不持有任何业务表 SQL。
- **私有凭据目录**：节点私有文件存储由子包 `internal/store/credential` 负责（提供按命名空间的 `0700`/`0600`/`O_NOFOLLOW`/原子写原语，以及 `sandboxes/` 与 `secrets/` 管理）；PKI 文件布局与离线备份恢复（`BackupState` / `RestoreBackup`，仅打包 `silo.db` 与 `credentials/sandboxes/`）归属 `internal/application`，Preview 双密钥归属 `internal/dataplane`。
