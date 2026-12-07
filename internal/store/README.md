# `internal/store` 契约

`internal/store` 独占单宿主状态目录（`0700`）、`writer.lock`（`flock` 排他锁）、`silo.db`（WAL、`synchronous=FULL`、`foreign_keys=ON`）以及私有凭据目录 `credentials/`。

- **打开校验**：核对目录权限 `0700`、非 symlink、排他 `flock`、以及已有库的 `PRAGMA application_id` / `user_version`；开发阶段 `user_version` 固定为 0，表结构维护在 `migrations/000000_baseline.up.sql`。
- **写串行化**：所有业务写事务统一经 `Database.WriteTx` / `store.WithWriteTx` 持有单写者互斥锁，外部包不直接绕过写锁执行写 SQL。
- **节点容量**：`HostUsage` 直接从活跃资源表（`vms`、`snapshots`、`images`、`image_caches`）求和。
- **凭据与备份**：`CredentialStore` 管理 `credentials/sandboxes/`（可随备份导出）以及节点私有目录 `credentials/secrets/`、`credentials/pki/`、`credentials/preview/`（绝不入库或进离线备份）。`BackupState` / `RestoreBackup` 使用 `VACUUM INTO` 与 `backup.json` 文件摘要完成离线备份与恢复。
