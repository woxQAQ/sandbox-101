# Silo 资源架构

Silo 是单宿主唯一持久控制面。`cmd/silo` 同时提供同步业务 HTTP 与本地私有管理 UDS；`internal/` 独占一份 SQLite 数据库和节点私有凭据目录，围绕资源表（`sandboxes`、`vms`、`snapshots`、`images`、`tenants`）直接管理生命周期、配额、恢复与 GC。`internal/host/{types,storage,erofs,guest,net,ch}` 执行明确指定的宿主效果并返回现场观测，不打开控制数据库，也没有自主重试或恢复循环。

```mermaid
flowchart LR
    C[HTTP 客户端 / Go SDK] --> B[业务 HTTP]
    M[siloctl] --> U[私有管理 UDS]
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
- `internal/cli`：基于 `pflag` 的零额外依赖轻量命令树模型（`Command`），供 `cmd/silo` 与 `cmd/siloctl` 统一声明子命令、继承/本地 flag 边界、参数校验与帮助输出。
- `internal/auth`：无 SQL 认证叶子包（`Principal`、`Authenticator`、`TokenDigest`），通过接口查询租户与 sandbox token 摘要。
- `internal/syncutil`：轻量键锁（`KeyedLocks`）与关闭生命周期屏障（`Lifetime`）。
- `internal/migration`：维护 [SQLite baseline](../internal/migration/000000_baseline.up.sql)，提供 `InstallBaseline` 和 `VerifyIdentity`。`sqlc` 与 `internal/store` 共享同一份 schema。
- `internal/store`：独占 `<StateDir>`（`silo.db`、`writer.lock`、`credentials/`、`audit/`）与 `<DataDir>`（`images/`、`vms/`、`snapshots/`），提供 `Database.WriteTx` 写序列化锁、文档编解码与底层导出/只读校验原语（`ExportDatabase`、`OpenReadOnly`、`CreateWriterLock`），不持有业务表 SQL 或备份策略；子包 `internal/store/credential` 负责 `<StateDir>/credentials/` 私有文件存储原语（`0700`/`0600`/`O_NOFOLLOW`/原子写），子包 `internal/store/snapshot` 负责 `snapshots/snap-*` 的原子落盘、从磁盘校验 manifest 身份和摘要与进程内读者钉扎（`Pin`/`Pinned`）。
- `internal/tenant`：拥有 `tenants` 表读写，并直接从活跃 `sandboxes` 与 `snapshots` 聚合租户用量（`CurrentUsage`）。
- `internal/netguard`：供镜像拉取和出网代理共用的目标 IP 校验规则。
- `internal/registry`：隔离外部 OCI registry 拉取驱动（ORAS）、公网 HTTPS + `netguard` 拨号守卫与慢滴传输监控（32 KiB / 30s），在装配层注入 `internal/image`。
- `internal/image`：拥有 `images`、`image_references` 与 `image_caches`，执行引用解析、归档导入、OCI/EROFS 物化与安全清理，通过窄接口驱动远端拉取并通过 `HostDiskUsage` 核验节点磁盘预算。
- `internal/egress/types`：零外部依赖契约叶子包，承载 `Secret`、`Binding`、`BindingTarget`、`DirectPolicy` 与 `AuditEvent`，使控制面与数据面不直接依赖重出网代理实现包 `internal/egress`。
- `internal/sandbox`：核心控制面，直接拥有 `sandboxes`、`vms`、`snapshots`、`templates`、`checkpoints`、`boot_caches`、`idempotency_keys` 持久化、节点宿主容量聚合（`HostUsage`）、备份凭据一致性校验（`VerifySandboxTokenCredentials`）、激活期出口宿主集成（`ProxySockets` 代理 socket 属主交接与 direct 模式 `Verify`/`Teardown`），并在文件组织上按单一领域动词平铺切片同步 API 路径（`claim.go`、`pause.go`、`resume.go`、`release.go`、`configure.go`、`lease.go`、`checkpoint.go`、`template.go`、`build.go`、`fork.go`、`quarantine.go`）与后台对账路径（`reconcile_startup.go`、`reconcile_leases.go`、`reconcile_warm_pool.go`、`reconcile_gc.go`）。
- `internal/dataplane`：实时数据面准入（`Plane`，直接向 `egress` 核对活跃绑定代际与路径）、连接追踪与关停屏障（`Connections`）、JSONL 出网审计（`AuditLog`）与签名 Preview。
- `internal/gc`：统一资源清理与只读 `DryRun` 报告，负责回收 `deleting` 资源、无引用内部快照/缓存、过期凭据版本与过期幂等键。
- `internal/application`：装配应用（注入 `internal/registry`、`internal/egress` 与 `EnableEgress`/`ConfigureEgress` 选项）、承载离线运维命令（`BackupState`/`RestoreBackup`、`InspectStateReport`、`RotateEgressIntermediateCA`、`RotatePreviewKeys`），并驱动启动对账（接管存活 VM、标记崩溃残留为 `deleting`）与周期维护（租约收割、统一清理、warm pool 维持）。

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

1. **资源即状态**：`sandboxes`、`vms`、`snapshots`、`images` 各自携带显式状态（如 `creating`/`running`/`paused`/`deleting`/`terminated`/`quarantined`）以及 `sandboxes.config_revision`；`snapshots` 记录捕获归属、镜像摘要、规格、计费信息和 `manifest_sha256`。目录查询直接读取数据库中的镜像与规格，恢复时用摘要核验 `manifest.json`，核对身份、镜像与规格，再验证文件清单和兼容性。Template 和 Checkpoint 各自管理引用与 TTL。
2. **先落状态、后做外部效果**：创建前先插入 `creating`/`capturing`/`importing` 行并扣除容量；删除前先标记 `deleting`（Tombstone）；进程崩溃后重启时，统一 `Reconciler` 扫描中间态并按真实宿主观测收敛。
3. **外部进程与产物核验**：接管或终止 VMM 必须核对 PID + start_time + cgroup；`Inspect` 返回不确定或瞬时错误（`errs.StatusUncertain` / `errs.StatusTemporary`）时不把活 VM 当死 VM 回收。镜像与快照落地经过 digest 校验、fsync 与原子 rename；restore/clone 启动及接管验证 `/proc/PID/maps` 的 writable-private COW 映射。
4. **单对象隔离（Quarantine）**：若某台 VM 或 sandbox 在破坏性阶段留下不一致现场，仅将该对象标为 `quarantined` 阻止启动或接管，绝不阻断 daemon 启动或其他健康对象。
5. **安全删除**：删除遵循「标记 `deleting` → 确认 VMM 已停且无活跃引用（含 `snapshot.Store` 进程内读钉扎）→ 校验路径严格位于受控根目录且无 symlink 逃逸 → 幂等 `RemoveAll` → 删除 DB 行」。路径已不存在即视为删除完成。
6. **网络与凭据边界**：新实例默认 NIC off；direct 模式严格遵循 off → install policy → Control/Workload ready → on → final admission。第三方 secret 真值冻结在节点私有 `credentials/secrets/`，不入 SQLite、不进离线备份、不进 guest；configure 期间保持 `fenced=1` 阻断数据面，并撤销旧代理与活跃连接。

## 锁与生命周期

- 单机写事务统一经 `store.Database.WriteTx` 串行化；长耗时外部操作（CH 启停、磁盘拷贝、hash、guest RPC）绝不持有数据库写锁。
- 业务并发由按资源 ID 粒度的 `syncutil.KeyedLocks` 串行保护；在途快照读取由 `internal/store/snapshot` 进程内读钉扎保护。
- 优雅退出依次关闭接纳、撤销数据连接与代理、等待活跃请求结束、关闭后端与数据库，最后释放 `writer.lock`；退出不终止存活 VM，重启后由 `Reconciler` 接管。
