# Silo 资源集成契约

`github.com/woxQAQ/silo` 是单宿主控制面与执行引擎的统一仓库。Silo 独占 `silo.db`、`writer.lock` 与 `credentials/`；`internal/host` 是同进程显式效果库，不接触控制数据库。

## 错误边界

控制面与 `internal/host` 统一使用普通 Go error（固定条件使用 `internal/errs` 中的 sentinel 并经 `errors.Is` 分支，不按错误文本判断语义）。HTTP 错误载荷 `types.APIError` 仅在 `internal/api` 边界构造，不进入持久化存储。

## 快照捕获、恢复与删除

1. **捕获（Capture）**：
   - 先插入 `snapshots(state='capturing')` 并准备 root-owned `0711` 父目录与 VMM-owned `ch` 子目录；
   - **先冻结后暂停（Freeze-before-Pause）**：在 `backend.Pause` 之前通过 Control `2046` 调用 `Freeze(op_id)` 将客体 `workload/` cgroup 冻结至 `frozen 1`（模板构建由 `prepare_template` 预冻结并排空在途管道，捕获复用其 `freeze_gen`）。若 `Freeze` 返回明确拒绝（如旧客体 `ErrIncompatible`）则零围栏失败；若返回 `StatusUncertain`（如响应丢失或请求取消），在独立有界 `detachedRecoveryContext`（10s）内发送 `Thaw{op_id, abort:true}` 补偿，补偿亦失败则立刻硬围栏（`fenced=1, FenceReason="capture_recovery_uncertain"`）。
   - 暂停 CH 并捕获 VM 状态和独立可写盘。运行中创建检查点和 Fork 在文件封存前先 `Unpause` 再发送带代次匹配 `Thaw(op_id, freeze_gen)`（遇 `StatusUncertain` 幂等重试一次；若恢复失败则放弃发布并硬围栏）。Pause 成功后关闭旧 VM。
   - 持久捕获计算内容摘要，封存文件并记录 `file_stats`。只有运行中 Fork 的临时捕获可省略内容哈希。`SealAndCommit` 写入 `manifest.json`，显式记录 `tenant_id`（系统产物为空字符串）与 `guest_features: ["workload_freezer"]`。fsync 后原子 rename 到 `snapshots/snap-*`。核对身份、归属、镜像和规格后，在同一写事务内将产物转为 `ready` 并建立首个持久引用。临时 Fork 持有 Pin 到最后一个分支结束。
2. **恢复、两阶段激活与克隆（Restore / Two-Phase Activation / Clone）**：
   - 在串行写事务内复核来源和 `ready` 状态并取得 Pin，在事务外读取磁盘 manifest 并强校验 `guest_features` 包含 `"workload_freezer"`（缺少该特性的旧模板在启动 VMM 前即返回 `ErrIncompatible`，旧 BootCache / 暖池由维护器自动淘汰重建）。预留 VM 时再次检查租户、TTL、映射与摘要。删除先提交会阻止预留。预留先提交则允许已接纳的读取完成。
   - 克隆热路径经 `internal/host/storage` 校验快照目录与封存产物的 `(dev, ino, mode, size, mtime)` 身份，拷贝独立可写盘（优先 `FICLONE` reflink）与私有 config/state（fsync 后原子发布），对不可变 RAM 建立 hardlink 并复核精确 inode 身份，不在热路径重复全量内容哈希扫描；完整内容摘要校验保留在快照封存发布与离线 `silo doctor`；
   - 启动及重启接管均校验真实 `/proc/PID/maps` 的 writable-private COW 映射，拒绝 shared mapping 或 eager fallback；恢复后 `SystemAgent(..., restore=true)` 动态复核 `ping` 返回 `workload_freezer` 且 `frozen=true`，**暖池 VM 在被 Claim 前始终保持 `frozen=true` 驻留**；
   - **两阶段激活与 `Fork` 批次屏障**：`prepareActivation` 在客体保持冻结（`activate(keep_frozen=true)`）下依次完成 `reseed`、建连后现采时间戳的 `clock_sync`（Warm Claim 额外在领用瞬间再次 `SyncClock`）、身份/env/CA 配置、宿主 Egress 绑定与 Direct 网卡策略启用；待全部准备就绪后（批量 `Fork` 需等全部分支完成阶段 1），阶段 2 `releaseWorkload` 才统一发出 `Thaw(reclaim=true)`（冷启走 `activate(keep_frozen=false)`）并复核 Workload `info`（`active && !quiesced && !frozen`）。
   - 启动成功后记录 `vms.backing_snapshot_id` 与 `memory_path`，随后释放内存 `SnapshotPins`。
3. **安全删除（Tombstone + 幂等清理）**：
   - VM 进入 `deleting` 后才能清盘。删除模板和检查点时只移除相应业务行。
   - 清理器对 `deleting` VM 先 `Inspect` 确认进程退出（存活则 `Stop`；`errs.StatusUncertain` / `errs.StatusTemporary` 暂缓重试），卸载 direct 网络策略，校验目录位于 `<StateDir>/vms/` 内且无 symlink 逃逸后执行幂等 `RemoveAll`，随后删除 `vms` 行；
   - 在解除引用的事务内检查 `templates`、`checkpoints`、`boot_caches` 和 `sandboxes.suspended_snapshot_id`。无引用且无 Pin 时标记 `deleting`，提交后复核再删盘，最后删除行。`vms.backing_snapshot_id` 仅供追踪与暖池匹配，克隆 VM 通过独立 hardlink 继续引用 RAM。所有捕获统一存放于 `<DataDir>/snapshots/snap-*`。
   - 目录已不存在视为删除完成。

## 启动对账与 GC

- **启动对账（`Reconciler.Startup`）**：在开放 HTTP/UDS 之前检查 `vms`、`sandboxes`、`snapshots`、`images`：
  - `vms(state='running')`：经 `Backend.Inspect` 核验 PID/start_time/cgroup/COW 映射（PID 复用但归属 cgroup scope 已空时直接判定已退出，仅在 scope 仍非空时返回 `StatusUncertain`），存活且未暂停则接管并重绑代理/网络；**存活且处于 `Paused` 态**时，非 sandbox/残留 VM 直接标 `deleting`，未硬围栏的运行态 sandbox 先落盘 `fenced=1, FenceReason="rebind_in_progress"`，在 `5s` 超时内强制断网并 `Unpause`（客体业务 cgroup 仍保持冻结），随后由 `Rebind` 重入完成网络重绑与 `Thaw(reclaim=true)` 后清零围栏（`Rebind` 中途崩溃可幂等重入，客体解冻失败则升级为硬围栏 `capture_recovery_uncertain` 直至显式 `Configure` 或 `Release`）；已死则收敛为 `stopped`/`failed`，`errs.StatusUncertain` / `errs.StatusTemporary` 保留原状告警；
  - 崩溃残留的 `creating`/`capturing`/`importing` 和无持久引用的 `ready` 快照转为 `deleting`，由后台 GC 清盘。
  - 单个异常对象标记为 `quarantined` 并跳过，绝不阻塞 daemon 启动；可通过管理 UDS `quarantine list / inspect / purge` 安全核验宿主 cgroup 现场并回收目录、网络、cgroup 与 DB 行，释放被占压的宿主容量与租户配额。
- **周期维护与 `siloctl gc`**：同一套清理逻辑处理租约到期、`deleting` 资源、无引用内部快照与 `image_caches`、过宽限期的孤儿 `credentials/secrets/` 与过期 `idempotency_keys`。`--dry-run` 只读枚举候选集，不修改数据库或磁盘。

## 离线备份与恢复

停服后执行 `silo backup DIR`，持有同一 `writer.lock`，通过 `VACUUM INTO` 导出 `silo.db` 并复制可重交付的 `credentials/sandboxes/`（排除 `credentials/secrets/`、`credentials/pki/`、`credentials/preview/` 与审计日志），写出带文件 SHA-256 的 `backup.json`。

`silo restore-backup DIR` 校验 `backup.json` 摘要后将数据库与凭据恢复到新的私有目录，恢复完成后即可正常启动与运行 `doctor` 诊断。
