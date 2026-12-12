# Silo 资源集成契约

`github.com/woxQAQ/silo` 是单宿主控制面与执行引擎的统一仓库。Silo 独占 `silo.db`、`writer.lock` 与 `credentials/`；`internal/host` 是同进程显式效果库，不接触控制数据库。

## 错误边界

控制面与 `internal/host` 统一使用普通 Go error（固定条件使用 `internal/errs` 中的 sentinel 并经 `errors.Is` 分支，不按错误文本判断语义）。HTTP 错误载荷 `types.APIError` 仅在 `internal/api` 边界构造，不进入持久化存储。

## 快照捕获、恢复与删除

1. **捕获（Capture）**：
   - 先插入 `snapshots(state='capturing')` 并准备 root-owned `0711` 父目录与 VMM-owned `ch` 子目录；
   - pause CH、执行状态捕获与独立 writable disk 拷贝，随即 unpause 源 VM；
   - 在暂停窗口外完成产物内容摘要（`sparse-sha256-v1:`，按前缀与历史 `sha256:` 兼容校验）、`SealTree` 封存（`0444` 只读，并在 `fsync` 后对冷快照页执行 `POSIX_FADV_DONTNEED`）并记录各产物 `(dev, ino, mode, size, mtime)` 到 `file_stats`，写 `manifest.json`、fsync 并原子 rename 到最终快照目录，更新 `snapshots(state='ready', manifest=...)`。
2. **恢复与克隆（Restore / Clone）**：
   - 先获取进程内 `SnapshotPins` 再从 `snapshots` 校验发布/过期可见性并读取 manifest（消除加载到加 pin 之间的并发 GC 删盘竞态）；
   - 克隆热路径经 `internal/host/storage` 校验快照目录与封存产物的 `(dev, ino, mode, size, mtime)` 身份，拷贝独立可写盘（优先 `FICLONE` reflink）与私有 config/state（fsync 后原子发布），对不可变 RAM 建立 hardlink 并复核精确 inode 身份，不在热路径重复全量内容哈希扫描；完整内容摘要校验保留在快照封存发布与离线 `silo --mode doctor`；
   - 启动及重启接管均校验真实 `/proc/PID/maps` 的 writable-private COW 映射，拒绝 shared mapping 或 eager fallback；
   - 启动成功后记录 `vms.backing_snapshot_id` 与 `memory_path`，随后释放内存 `SnapshotPins`。
3. **安全删除（Tombstone + 幂等清理）**：
   - 逻辑删除将资源行状态置为 `deleting`；
   - 清理器对 `deleting` VM 先 `Inspect` 确认进程退出（存活则 `Stop`；`errs.StatusUncertain` / `errs.StatusTemporary` 暂缓重试），卸载 direct 网络策略，校验目录位于 `<StateDir>/vms/` 内且无 symlink 逃逸后执行幂等 `RemoveAll`，随后删除 `vms` 行；
   - 清理器对 `deleting`（或无引用且 `published=0` 的内部）snapshot 核对无 `sandboxes.snapshot_id` 且内存 `SnapshotPins==0` 后（克隆 VM 通过独立 POSIX hardlink 引用只读 RAM），校验路径位于 `<DataDir>/snapshots/`（`gold-*` 为 `<DataDir>/goldens/`）内并幂等 `RemoveAll`，随后删除 `snapshots` 行；`kind='golden' AND state='ready'` 的系统 golden 永不进入回收候选，只有暖池目标被移除后由维护器先标 `deleting` 再回收；
   - 目录已不存在视为删除完成。

## 启动对账与 GC

- **启动对账（`Reconciler.Startup`）**：在开放 HTTP/UDS 之前检查 `vms`、`sandboxes`、`snapshots`、`images`：
  - `vms(state='running')`：经 `Backend.Inspect` 核验 PID/start_time/cgroup/COW 映射（PID 复用但归属 cgroup scope 已空时直接判定已退出，仅在 scope 仍非空时返回 `StatusUncertain`），存活则接管并重绑代理/网络，已死则收敛为 `stopped`/`failed`，`errs.StatusUncertain` / `errs.StatusTemporary` 保留原状告警；
  - 崩溃残留的 `creating`/`capturing`/`importing` 统一转为 `deleting`；
  - 单个异常对象标记为 `quarantined` 并跳过，绝不阻塞 daemon 启动；可通过管理 UDS `quarantine list / inspect / purge` 安全核验宿主 cgroup 现场并回收目录、网络、cgroup 与 DB 行，释放被占压的宿主容量与租户配额。
- **周期维护与 `admin gc`**：同一套清理逻辑处理租约到期、`deleting` 资源、无引用内部快照与 `image_caches`、过宽限期的孤儿 `credentials/secrets/` 与过期 `idempotency_keys`。`--dry-run` 只读枚举候选集，不修改数据库或磁盘。

## 离线备份与恢复

停服后执行 `silo --mode backup --backup DIR`，持有同一 `writer.lock`，通过 `VACUUM INTO` 导出 `silo.db` 并复制可重交付的 `credentials/sandboxes/`（排除 `credentials/secrets/`、`credentials/pki/`、`credentials/preview/` 与审计日志），写出带文件 SHA-256 的 `backup.json`。

`silo --mode restore-backup --backup DIR` 校验 `backup.json` 摘要后将数据库与凭据恢复到新的私有目录，恢复完成后即可正常启动与运行 `doctor` 诊断。
