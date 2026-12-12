# Silo 资源架构

Silo 是单宿主唯一持久控制面。`cmd/silo` 同时提供同步业务 HTTP 与本地私有管理 UDS；`internal/` 独占一份 SQLite 数据库和节点私有凭据目录，围绕资源表（`sandboxes`、`vms`、`snapshots`、`images`、`tenants`）直接管理生命周期、配额、恢复与 GC。`internal/host/{types,storage,erofs,guest,net,ch}` 执行明确指定的宿主效果并返回现场观测，不打开控制数据库，也没有自主重试或恢复循环。

```mermaid
flowchart LR
    C[siloctl / SDK] --> B[业务 HTTP]
    M[siloctl admin] --> U[私有管理 UDS]
    B --> H[Silo 资源控制面 & Reconciler]
    U --> H
    H --> D[(唯一 SQLite / 凭据目录)]
    H --> L[internal/host 显式宿主效果]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H --> A[Control 与 Workload 接纳]
    L --> C2[Control 协作]
```

内部职责按无环 DAG 组织，`internal/application.App` 装配组件、启动对账并管理优雅关停顺序：

```mermaid
flowchart TD
    App["internal/application.App (装配 & Reconciler)"] --> API[internal/api HTTP/UDS]
    App --> Data[internal/dataplane]
    App --> GC[internal/gc]
    API --> Data
    API --> GC
    API --> SB[internal/sandbox]
    API --> Image[internal/image]
    API --> Tenant[internal/tenant]
    API --> Auth[internal/auth]
    GC --> SB
    GC --> Image
    Data --> SB
    SB --> Image
    SB --> Tenant
    SB --> Store[internal/store.State]
    Image --> Store
    Tenant --> Store
```

各核心内部包边界：
- `internal/auth`：无 SQL 认证叶子包（`Principal`、`Authenticator`、`TokenDigest`），通过接口查询租户与 sandbox token 摘要。
- `internal/syncutil`：轻量键锁（`KeyedLocks`）与关闭生命周期屏障（`Lifetime`）。
- `internal/migration`：维护 SQLite 基线表结构（`000000_baseline.up.sql`）以及 `PRAGMA application_id` / `user_version` 建库与身份校验（`InstallBaseline`、`VerifyIdentity`），作为 `sqlc` 与 `internal/store` 的统一 schema 来源。
- `internal/store`：独占 `<StateDir>`（`silo.db`、`writer.lock`、`credentials/`、`audit/`）与 `<DataDir>`（`images/`、`vms/`、`snapshots/`、`goldens/`），提供 `Database.WriteTx` 写序列化锁、文档编解码与底层导出/只读校验原语（`ExportDatabase`、`OpenReadOnly`、`CreateWriterLock`），不持有业务表 SQL 或备份策略；子包 `internal/store/credential` 负责 `<StateDir>/credentials/` 私有文件存储原语（`0700`/`0600`/`O_NOFOLLOW`/原子写），子包 `internal/store/snapshot` 负责 `<DataDir>/{goldens,snapshots}/` 磁盘落盘、`gold-`/`tpl-`/`ckpt-` 前缀、`manifest.json` 摘要校验/缓存、`kind` 与 ID 前缀一致性校验与进程内读者钉扎（`Pin`/`Pinned`）。
- `internal/tenant`：拥有 `tenants` 表读写，并直接从活跃 `sandboxes` 与 `snapshots` 聚合租户用量（`CurrentUsage`）。
- `internal/image`：拥有 `images` 与 `image_caches`，同步执行 OCI/EROFS 物化导入、目录查询与安全清理（通过消费方 `HostDiskUsage` 端口核验节点磁盘预算）。
- `internal/sandbox`：核心控制面，直接拥有 `sandboxes`、`vms`、`snapshots`、`idempotency_keys` 持久化、节点宿主容量聚合（`HostUsage`）、备份凭据一致性校验（`VerifySandboxTokenCredentials`）、激活期出口宿主集成（`ProxySockets` 代理 socket 属主交接与 direct 模式 `Verify`/`Teardown`），并在文件组织上区分同步 API 路径（`claim.go`、`lifecycle.go`、`build.go`、`fork.go`、`service.go`、`quarantine.go`）与后台对账路径（`reconcile_startup.go`、`reconcile_leases.go`、`reconcile_warm_pool.go`、`reconcile_gc.go`）。
- `internal/dataplane`：实时数据面准入（`Plane`，直接向 `egress` 核对活跃绑定代际与路径）、连接追踪与关停屏障（`Connections`）、JSONL 出网审计（`AuditLog`）与签名 Preview。
- `internal/gc`：统一资源清理与只读 `DryRun` 报告，负责回收 `deleting` 资源、无引用内部快照/缓存、过期凭据版本与过期幂等键。
- `internal/application`：装配应用（含内置默认真实 `egress.Manager` 组装与 `EnableEgress`/`ConfigureEgress` 选项）、承载离线运维命令（`BackupState`/`RestoreBackup`、`InspectStateReport`、`RotateEgressIntermediateCA`、`RotatePreviewKeys`），并驱动启动对账（接管存活 VM、标记崩溃残留为 `deleting`）与周期维护（租约收割、统一清理、warm pool 维持）。

私有 `sqlc` 位于 `internal/{tenant,image,sandbox}`，生成代码在各自 `internal/dbgen/`。

## 职责与执行边界

| 组件 | 权威与职责 |
|---|---|
| Silo | 资源状态与归属、租户与宿主容量、生命周期编排、启动对账与 GC、数据面准入 |
| `internal/host` | 明确对象上的 prepare/launch/inspect/stop、capture/copy/hash/fsync/seal、restore COW 验证、network/nft、安全目录删除 |
| Cloud Hypervisor | guest 执行、虚拟设备、pause/drain、机器状态保存与加载 |
| sandbox-init | initramfs 内挂载 EROFS/ext4/OverlayFS，将 PID 1 交给 systemd |
| sandbox-agent | Control(2046) / Workload(2048) 双门户 RPC；guest 回复不证明可信 |
| 宿主部署 | KVM 权限、存储/网络硬限额、cgroup parent、可信工具与宿主验收 |

## 持久化、崩溃恢复与安全边界

Silo 信任受自身 `flock` 与 `0700/0600` 权限保护的私有 SQLite 数据库，不在库内维护无密钥防篡改 hash 或通用 DAG 引擎，所有 fail-closed 保护集中在**控制面 DB ↔ 外部物理世界**边界：

1. **资源即状态**：`sandboxes`、`vms`、`snapshots`、`images` 各自携带显式状态（如 `creating`/`running`/`paused`/`deleting`/`terminated`/`quarantined`）以及 `sandboxes.config_revision`；`snapshots` 仅保存索引、权限、TTL、配额与 `manifest_sha256` 锚点，完整 `image`/`shape`/文件统计以不可变 `manifest.json` 为单一真源。
2. **先落状态、后做外部效果**：创建前先插入 `creating`/`capturing`/`importing` 行并扣除容量；删除前先标记 `deleting`（Tombstone）；进程崩溃后重启时，统一 `Reconciler` 扫描中间态并按真实宿主观测收敛。
3. **外部进程与产物核验**：接管或终止 VMM 必须核对 PID + start_time + cgroup；`Inspect` 返回不确定或瞬时错误（`errs.StatusUncertain` / `errs.StatusTemporary`）时不把活 VM 当死 VM 回收。镜像与快照落地经过 digest 校验、fsync 与原子 rename；restore/clone 启动及接管验证 `/proc/PID/maps` 的 writable-private COW 映射。
4. **单对象隔离（Quarantine）**：若某台 VM 或 sandbox 在破坏性阶段留下不一致现场，仅将该对象标为 `quarantined` 阻止启动或接管，绝不阻断 daemon 启动或其他健康对象。
5. **安全删除**：删除遵循「标记 `deleting` → 确认 VMM 已停且无活跃引用（含 `snapshot.Store` 进程内读钉扎）→ 校验路径严格位于受控根目录且无 symlink 逃逸 → 幂等 `RemoveAll` → 删除 DB 行」。路径已不存在即视为删除完成。
6. **网络与凭据边界**：新实例默认 NIC off；direct 模式严格遵循 off → install policy → Control/Workload ready → on → final admission。第三方 secret 真值冻结在节点私有 `credentials/secrets/`，不入 SQLite、不进离线备份、不进 guest；configure 期间保持 `fenced=1` 阻断数据面，并撤销旧代理与活跃连接。

## 锁与生命周期

- 单机写事务统一经 `store.Database.WriteTx` 串行化；长耗时外部操作（CH 启停、磁盘拷贝、hash、guest RPC）绝不持有数据库写锁。
- 业务并发由按资源 ID 粒度的 `syncutil.KeyedLocks` 串行保护；在途快照读取由 `internal/store/snapshot` 进程内读钉扎保护。
- 优雅退出依次关闭接纳、撤销数据连接与代理、等待活跃请求结束、关闭后端与数据库，最后释放 `writer.lock`；退出不终止存活 VM，重启后由 `Reconciler` 接管。
