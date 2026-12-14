# Silo 资源架构

Silo 是单宿主唯一持久控制面。`cmd/silo` 负责 CLI 与配置解析并交由唯一组合根 `internal/application` 启动同步业务 HTTP 与本地私有管理 UDS；`internal/` 独占一份 SQLite 数据库和节点私有凭据目录，围绕资源表（`sandboxes`、`vms`、`snapshots`、`images`、`tenants`）直接管理生命周期、配额、恢复与 GC。顶层契约包 `internal/host` 定义显式宿主边界，子包适配器 `internal/host/{ch,erofs,guest,net,storage}` 执行明确指定的宿主效果并返回现场观测，不打开控制数据库，也没有自主重试或恢复循环。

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

内部职责按无环 DAG 组织，`internal/application` 是唯一组合根（Composition Root），负责装配服务图、注入具体驱动适配器、暴露业务/管理 HTTP Handler、驱动启动对账与优雅关停顺序：

```mermaid
flowchart TD
    App["internal/application (唯一组合根 & Reconciler)"] --> API[internal/api HTTP/UDS]
    App --> Data[internal/dataplane]
    App --> Audit[internal/audit]
    App --> Proxy[internal/egress/proxy]
    App --> Reg[internal/registry]
    App --> SQLite[internal/store/sqlite]
    App --> CH[internal/host/ch + guest]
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
    SB --> Store[internal/store 契约]
    Image --> Store
    Tenant --> Store
```

各核心内部包边界：
- `internal/cli`：基于 `pflag` 的零额外依赖轻量命令树模型（`Command`），供 `cmd/silo` 与 `cmd/siloctl` 统一声明子命令、继承/本地 flag 边界、参数校验与帮助输出。
- `internal/auth`：无 SQL 认证叶子包（`Principal`、`Authenticator`、`TokenDigest`），通过消费端窄接口查询租户与 sandbox token 摘要。
- `internal/syncx`：轻量键锁（`KeyedLocks`）、关闭生命周期屏障（`Lifetime`）与接纳排空闸门（`AdmissionGate`）。
- `internal/migration`：维护 [SQLite baseline](../internal/migration/000000_baseline.up.sql)，提供 `InstallBaseline` 和 `VerifyIdentity`。`sqlc` 与 `internal/store/sqlite` 共享同一份 schema。
- `internal/store`：零 SQLite 驱动依赖的顶层持久化契约包（`DBTX`、`TransactionalDB`、`Handle`、`WithReadTx`、`WithWriteTx`、`WithWriteTxIf`、`ErrWriteTxRequired`、JSON 编解码）；子包适配器 `internal/store/sqlite` 隔离 `modernc.org/sqlite`、`<StateDir>`（`silo.db`、`writer.lock` 排他锁）与 `Database.WriteTx` 单写者互斥锁（并通过 `Handle().Database` 拒绝绕过 `WithWriteTx` 的裸 `ExecContext`/可写 `BeginTx`）；`internal/store/storetest` 提供同级契约测试套件；`internal/store/backup` 封装离线备份与恢复；`internal/store/credential` 负责 `<StateDir>/credentials/` 私有文件存储原语；`internal/store/snapshot` 负责 `snapshots/snap-*` 原子落盘、manifest 校验与进程内读钉扎（`Pin`/`Pinned`）。
- `internal/host`：零宿主驱动依赖的顶层宿主契约包（`Backend`、`NetworkPolicyBackend`、`QuarantineBackend`、`GuestAgent`、`Resource`、`Config`、`NetworkPolicy`、`GuestActivation`、`GuestSocket`）；子包适配器 `internal/host/{ch,erofs,guest,net,storage}` 隔离 Cloud Hypervisor、`go-erofs`、vsock RPC、`netlink`/`nftables` 与 COW 存储；`internal/host/hosttest` 提供同级契约测试套件。
- `internal/egress`：零外部依赖的顶层出网契约包（`Secret`、`Binding`、`BindingTarget`、`DirectPolicy`、`AuditEvent`、`Portal`）；子包适配器 `internal/egress/proxy` 隔离 `go-socks5`、HTTP/TLS MITM 代理与托管/外部 PKI 管理；`internal/egress/egresstest` 提供同级契约测试套件。
- `internal/audit`：拥有独立互斥锁与轮转生命周期的节点私有 JSONL 出网审计日志包（`Log`、`Options`、`Open`），由组合根注入 `egress/proxy` 与 `Reconciler`。
- `internal/netguard`：供镜像拉取和出网代理共用的目标 IP 校验规则。
- `internal/registry`：隔离外部 OCI registry 拉取驱动（ORAS）、公网 HTTPS + `netguard` 拨号守卫与慢滴传输监控（32 KiB / 30s），在组合根注入 `internal/image`。
- `internal/tenant`：拥有 `tenants` 表读写，并直接从活跃 `sandboxes` 与 `snapshots` 聚合租户用量（`CurrentUsage`）。
- `internal/image`：拥有 `images`、`image_references` 与 `image_caches`，执行引用解析、归档导入、OCI/EROFS 物化与安全清理，通过消费端窄接口 `RemoteRepository` 驱动远端拉取并通过 `HostDiskUsage` 核验节点磁盘预算。
- `internal/sandbox`：核心控制面，直接拥有 `sandboxes`、`vms`、`snapshots`、`templates`、`checkpoints`、`boot_caches`、`idempotency_keys` 持久化、锁层级所有权（`Locks`：`Idem → Lifecycle → Config → VM → WriteTx`）、节点宿主容量聚合（`HostUsage`）、备份凭据一致性校验与激活期出口宿主集成，按单一领域动词与 `<topic>_<subtopic>.go` 二级前缀平铺切片同步 API 路径（`sandbox.go`、`claim.go`、`pause.go`、`resume.go`、`release.go`、`configure.go`、`lease.go`、`checkpoint.go`、`template.go`、`build.go`、`fork.go`、`fork_branch.go`、`quarantine.go`、`quarantine_inspect.go`、`quarantine_purge.go`）与后台对账路径（`reconcile_startup.go`、`reconcile_leases.go`、`reconcile_warm_pool.go`、`reconcile_gc.go`）。
- `internal/dataplane`：实时数据面准入（`Plane`，借用 `sandbox.Locks` 与 `egress` 核对活跃绑定代际与路径）、连接追踪与关停屏障（`Connections`）与签名 Preview。
- `internal/gc`：统一资源清理与只读 `DryRun` 报告，负责回收 `deleting` 资源、无引用内部快照/缓存、过期凭据版本与过期幂等键。
- `internal/application`：唯一组合根，装配全部领域服务、宿主机后端（`OpenHost`）、HTTP/UDS 服务监听与维护循环（`Serve`/`Maintain`）、离线运维薄入口（`ops.go`）以及启动对账与周期维护（`Reconciler`）。

私有 `sqlc` 位于 `internal/{tenant,image,sandbox}`，生成代码在各自 `internal/dbgen/`。

## 包与文件组织规范

本仓遵循以下包与文件划分规则：

### 包划分规则
1. **端口-适配器 + 重依赖防火墙**：统一遵循「顶层契约包 + 子包适配器 + 同级契约测试包」（如 `internal/host` + `host/{ch,erofs,guest,net,storage}` + `host/hosttest`、`internal/egress` + `egress/proxy` + `egress/egresstest`、`internal/store` + `store/sqlite` + `store/storetest`），不将重外部驱动（`modernc.org/sqlite`、`go-socks5`、`oras-go/v2`、`nftables`/`netlink`/`netns`、`go-erofs`、`gin`）泄漏到顶层契约或领域控制面包。
2. **唯一的组合根（Composition Root）**：`internal/application` 是唯一装配点，负责实例化具体适配器、注入锁层级并暴露运行入口；`cmd/silo` 仅做 CLI/配置解析，领域/数据面/API 包不直接导入具体驱动适配器。
3. **按锁与状态所有权边界决定独立成包**：拥有独立互斥锁与生命周期的能力抽成独立 package（如 `internal/audit`、`internal/limiter`、`internal/store/credential`、`internal/store/snapshot`），共享同一套锁和强不变式的核心状态机保持单包平铺。
4. **谁使用、谁定义接口**：消费端按需定义窄接口（如 `sandbox.Guest`、`sandbox.Egress`、`sandbox.ImageResolver`、`dataplane.InstanceInspector`、`dataplane.PlaneGuest`、`image.RemoteRepository`、`api.NodeControl`），实现适配器包不定义提供方接口。

### 文件划分与命名规则
1. **包同名主文件 `<pkg>.go` 承载骨架与词汇**：每个非生成生产包以 `<pkg>.go`（或 Linux 专属 `<pkg>_linux.go`）承载包注释、核心类型、错误词汇与构造函数。
2. **控制面大包按单动词与后台循环横向切片**：同一 Receiver 的大包（如 `internal/sandbox`、`internal/image`）按单个领域动词与后台对账循环平铺切片；复杂动词用 `<topic>_<subtopic>.go` 二级前缀继续劈开（如 `reconcile_*`、`quarantine_{inspect,purge}`、`fork_branch`、`nft_{compile,install,verify}_linux`），不建深目录。
3. **网络数据面包按数据包处理链路或子组件拆**：如 `internal/egress/proxy`（`socket`、`http`、`socks`、`mitm`、`tls`、`guard`、`secrets`、`pki`）与 `internal/dataplane`（`admission`、`auto_resume`、`binding_reconcile`、`connections`、`policy`、`preview`、`preview_keys`）。
4. **并发不变式由存储边界与运行时探针兜底**：写事务串行化由 `sqlite.State.Handle().Database` 在存储入口直接拦截非 `WithWriteTx` 写操作（返回 `store.ErrWriteTxRequired`，连 `sqlc` 误传非事务句柄一并拦截）；长耗时外部效果不持写锁由 `test/harness` 在全部组件测试中结合 `sqlite.Database.WriteLockFree()` 与同 goroutine 调用栈探针实时验证；共享键锁层级集中声明在 [internal/sandbox/locks.go](../internal/sandbox/locks.go)。
5. **跨平台隔离采用标准三文件 Build Tag 模式**：被跨平台纯 Go 包依赖的 OS 边界包（`internal/fsx`、`internal/unixsock`、`internal/store/sqlite`、`internal/store/credential`、`internal/application/host`）采用 `<name>.go` + `<name>_linux.go`（`//go:build linux`）+ `<name>_other.go`（`//go:build !linux`）；纯 Linux 宿主驱动和 CLI/SDK 保持简洁不强凑空壳。
6. **测试按行为场景与非功能属性拆分，非代码资产就近伴随**：不追求测试文件与源码 1:1 对应（如 `test/component/*`、`audit_limit_test.go`、`pull_isolation_test.go`）；`queries.sql`、SQL baseline 与契约 `README.md` 紧邻所属包存放。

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

- 单机写事务统一经 `store.WithWriteTx` / `sqlite.Database.WriteTx` 串行化；长耗时外部操作（CH 启停、磁盘拷贝、hash、guest RPC）绝不持有数据库写锁。
- 业务并发遵循 [internal/sandbox/locks.go](../internal/sandbox/locks.go) 记录的锁层级 `Idem → Lifecycle → Config → VM → WriteTx`（dataplane 透明唤醒改由 `dataplane.wakeups` singleflight 去重，不在 `Resume` 期间持锁）；在途快照读取由 `internal/store/snapshot` 进程内读钉扎保护。
- 优雅退出依次关闭接纳、撤销数据连接与代理、等待活跃请求结束、关闭后端与数据库，最后释放 `writer.lock`；退出不终止存活 VM，重启后由 `Reconciler` 接管。
