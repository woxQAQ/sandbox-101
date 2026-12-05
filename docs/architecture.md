# Haven / Loom 资源架构

Haven 是单宿主唯一持久控制面。`cmd/haven` 同时提供业务 HTTP 与私有管理 UDS；`internal/` 独占一份 SQLite 数据库和节点私有凭据目录，统一授权、租户配额、资源/业务工作流、恢复与 GC。`internal/loom/{types,storage,erofs,guest,net,ch}` 接收明确资源及冻结证明，通过强类型 Cloud Hypervisor REST 客户端、原生 `netlink`/`nftables`、OCI/EROFS 物化器与统一 vsock 客户端执行一次宿主效果并返回现场证据，没有控制数据库、自主重试或恢复循环。

```mermaid
flowchart LR
    C[havenctl / SDK] --> B[业务 HTTP]
    M[havenctl admin] --> U[私有管理 UDS]
    B --> H[Haven 接纳与工作流]
    U --> H
    H --> D[(唯一 SQLite / 凭据目录)]
    H --> L[internal/loom 显式宿主效果]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H --> A[Admin 与 Workload 接纳]
    L --> S[System 协作]
```

内部职责按严格无环 DAG 组织，`internal/application.App` 只构造组件、注入无状态协作端口并管理最终关闭顺序。业务 HTTP 通过 `internal/api.Services` 接收用例，管理 UDS 由 `internal/api` 分派节点状态、镜像、GC、供给清理和 operation 查询。两类 controller 均不反向依赖 `internal/application`。

```mermaid
flowchart TD
    App["internal/application.App (step registry & Reconciler)"] --> API[internal/api HTTP/UDS]
    App --> Data[internal/dataplane]
    App --> GC[internal/gc]
    API --> Data
    API --> GC
    API --> Tenant[internal/tenant]
    API --> Auth[internal/auth]
    GC --> Supply[internal/supply]
    Supply --> Sandbox["internal/sandbox (System)"]
    Data --> Sandbox
    Sandbox --> Machine[internal/machine]
    Machine --> Image[internal/image]
    Sandbox --> Tenant
    Supply --> Tenant
    Machine --> Workflow[internal/workflow]
    Workflow --> Auth
    Workflow --> Store[internal/store.State]
```

各核心内部包边界：
- `internal/auth`：纯无 SQL 认证叶子包（`Principal`、`Authentication`、`TokenDigest`），通过接口读取租户与 sandbox token 摘要。
- `internal/tenant`：拥有 `tenants` 与 `quota_resources` 读写及成本记账；节点级物理宿主容量预算（`HostBound`/`HostUsage`）收归 `internal/store/host_budget.go`。
- `internal/workflow`：统一持久 `operations`/`operation_steps` 仓储、幂等重试身份、按 operation 独立唤醒通道的 `Workers`（含单调 `seq` 防驱逐、持久指数退避 `next_retry_at`）、`Lifetime`、`AdmissionGate`、`KeyedLocks` 与共享 `Dispatcher`；不再持有业务领域锁。
- `internal/machine`：纯粹的底层物理资源包，仅拥有 `vms`/`vm_generations`/`snapshots`/`network_policies`/child link 与 `SnapshotDeletion`/`DirectPolicies`；不查询 `sandboxes` 表，不再依赖 `SandboxCollaborator` 或 `ownership` 包。
- `internal/sandbox`：通过 `sandbox.System`（`NewSystem` + `AttachSupply`）封装逻辑 sandbox 状态机、provisioning 执行、capture/stop/discard/release 协调、`Activations`（含进程内 egress binding 表）、`Lifecycle`、`Forks`、`Credentials` 用例、`OperationViews`、`ProjectOperation` 与 `CommandAdmission`；对 `supply` 仅依赖窄接口（`WarmPoolCustody`、`WarmClaimer`、`SupplyAdmitter`），对连接撤权仅依赖 `ConnectionRevoker`。
- `internal/supply`：位于 `sandbox` 之上，拥有 golden snapshot 构建、warm refill、warm claim（`WarmClaims` + 无状态 `PoolCustody`）与 `SupplyCleanup`。
- `internal/dataplane`：拥有实时数据面准入（`Plane`）、进程内连接追踪与关闭屏障（`Connections`）、同步 JSONL 出网审计（`AuditLog`）以及 proxy socket 归属校验（`ProxySockets`）。
- `internal/gc`：组合各 owner 的 GC 事实执行受控回收（含无引用节点私有凭据版本的宽限期清理）；节点 drain/status 统一由 `internal/workflow.AdmissionGate` 与 `internal/application.NodeControl` 承接。
- `internal/application`：组装并嵌入 `*sandbox.System`，生成进程 `Epoch`，并以单一声明式 step registry（`canonicalStepSpecs`）统一驱动只读打开校验（`StoreValidation`）与运行时恢复路由（`Reconciler`）；未知或未处理的未终结步骤显式返回 `ErrManualRecovery`。
- `internal/fsutil` 与 `internal/unixsock`：分别统一文件身份/删除回执（`FileIdentity`/`DeletionIntent`）、目录同步与受控私密 UDS 监听（`ListenOwned`/`ListenPrivate`）。

私有 sqlc 位于 `internal/{workflow,tenant,image,machine,sandbox,supply,gc,store}`，生成代码在各自 `internal/dbgen/`。生成行不越过 owner；semantic loader 保留 JSON 解码与历史证明。`internal/store.Database` 内部封装写事务序列化锁（`WriteTx`/`WithWriteTx`/`WithReadTx`），外部包不再接触裸写锁；见 [machine 契约](../internal/machine/README.md) 和 [store 契约](../internal/store/README.md)。

`store.State` 独占数据库、writer lock 和节点私有凭据存储（`store.CredentialStore`）；sandbox token 按对象签发并仅持久化摘要，egress secret 版本以 `{Value, Hosts, Header, Placeholder}` 冻结在本地 `credentials/secrets/` 且绝不进入离线备份，preview 凭据使用进程内临时签名密钥。各能力构造函数显式接收必需协作者，运行配置由独立 options 或故障注入参数传入；构造过程按拓扑序装配，无延迟 setter 或隐式全局容器。egress factory 只接收绑定到 `dataplane.AuditLog.Record`、`dataplane.ProxySockets`、`sandbox.DirectBindings` 的四项 `EgressCallbacks`。统一宿主 Guest 门户客户端位于 `internal/loom/guest`。

controller 不得绕过用例或回指 App，业务层不得手写 SQL、跨领域导入 dbgen 或恢复兼容 facade。SQLite 维护操作的范围见 [store 契约](../internal/store/README.md)。

业务 API 与客户端契约见 [Sandbox](sandbox-api.md)，配置、管理和备份见 [Haven control](haven-control.md)，资源步骤、引用和回收见 [集成契约](engine-integration.md)。旧双 daemon 的历史验收单列在 [历史验证记录](verification-history.md)，不作为当前源码的通过证据。

## 职责与执行边界

| 组件 | 权威与职责 |
|---|---|
| Haven | 接纳与幂等、永久授权来源、operations/steps、候选身份、预算/引用/费用、工作流恢复、GC 资格、最终数据交付 |
| Loom | 明确对象上的 prepare/launch/inspect/stop、capture/copy/hash/fsync/seal、restore COW 验证、network/nft、精确 inode 删除 |
| Cloud Hypervisor | guest 执行、虚拟设备、pause/drain、机器状态保存与加载 |
| sandbox-init | initramfs 内按 serial 挂载 EROFS/ext4/OverlayFS，再将 PID 1 交给 systemd |
| sandbox-agent | System 基础协作、Admin 激活、非特权 Workload RPC；回复不证明 guest 可信 |
| 宿主部署 | KVM 权限、存储/网络硬限额、cgroup parent、可信工具与材料、实际宿主资格验收 |

Go 用于宿主控制，Rust 用于静态 guest。生产入口使用真实 Linux/CH runtime；替身仅在测试中显式注入效果。SDK 与 `havenctl` 不依赖 Haven 控制、Loom 或 SQLite。管理 UDS 的内核 peer credential 是本地管理员身份边界，不是第二套资源 API。

当前仅支持固定 revision 的 CH，版本与 build receipt 见 [宿主部署](../deploy/host/README.md)。选择它依赖内置块设备 pause 排空已接纳 I/O 的能力；vhost-user 外部设备不获得同样捕获保证。更换 revision、格式或隔离限制须另行验证。跨宿主迁移、跨 VMM 快照、IPv6 direct、热插与在线 resize 不在当前范围。

## 持久操作、身份与原子交接

统一顺序为 **持久意图 → 外部效果 → 实际核验 → 原子责任交接**。

```mermaid
sequenceDiagram
    participant C as 调用方
    participant H as Haven
    participant D as SQLite
    participant L as Loom
    C->>H: 固定请求与幂等键
    H->>D: 同事务固定候选、预算、依赖和 step
    H->>L: 原 step 的明确输入
    L-->>H: 精确对象的 observation / proof / unknown
    H->>D: 重核当前归属并原子提交结果、witness、责任目的地
    H-->>C: 已提交状态或冻结终态交付
```

operation 的请求、认证 scope、幂等身份与已提交终态固定。资源 step 固定输入 hash、candidate 和 expected instance；同键异参冲突。取消调用方等待不会撤销已接纳意图。未知或部分效果保留候选、费用和依赖，不换新身份掩盖原结果。

VM ID 标识逻辑资源，instance 标识一次 VMM 执行。接管同时核对 PID/starttime/boot/executable/cgroup 与现场 receipt；PID、路径或当前 phase 不能单独授权信号与删除。原成功 step 的非空 witness 与当前归属共同核验，当前查询不能补造缺失历史证明。原失败也不会因 cleanup 成功而改成成功。

公开终态交付在原工作流事务内冻结；operation 查询在一个 SQLite snapshot 中读状态和 publication，不用后来 renew/configure/release 的当前 sandbox 重建历史结果。branch 终态同样固定，fork parent 消费原 branch delivery。

## 锁、事务与生命周期

sandbox 接纳、VM 长期生命周期、artifact 发布和短 SQLite 事务是不同边界。start/stop/capture/restore/network/delete 使用相同 VM 互斥域。多对象锁按稳定类别/ID 排序；长 syscall、guest RPC、hash/copy 与 CH 等待在全局 admission/ownership 短锁外进行。事务中不嵌套获取同连接事务。

副作用和完成核验位于同一生命周期保护内。最终发布短 guard 重核 operation、实例、settings generation、lease 与 fence。所有必要 SQL 写入检查实际影响行数；ABORT、IGNORE、COMMIT 失败均不能交付或退费。删除先建立持久 fence 和原 inode receipt，再执行 unlink/fsync，最后原子退休责任。

Haven 退出先停接纳、撤销连接/代理并等待已接纳数据 setup、HTTP handoff 和 worker 安全收尾，writer lock 最后释放。同步返回等待原 worker 释放 workflow guard。VMM 无 parent-death signal，位于独立 cgroup；daemon Close 不决定其生命周期。重启只接续可信原步骤，不重启未知机器。

## 存储、捕获与恢复

镜像的 OCI 语义、EROFS builder/设备表/限额由 [镜像物化](image-materialization.md) 单独定义。默认 shared layered 和显式 merged 保持独立不可变身份，同 digest 不自动转换。可写盘为独立 inode，guest copy-up、宿主 reflink 和 RAM private COW 是不同机制。

捕获先预留保守预算并记录原实例与 resume-required，再 pause CH、capture 和独立磁盘；独立捕获完成即恢复源。hash/fsync/seal/rename 在暂停窗口之外。root-owned 0711 父目录与 VMM-owned `ch` 叶分离；publication 是新的 root-private inode，保留源 write FD 不能修改它。Captured、Materialized、ArtifactsSynced 和 catalog 发布分别留有持久边界。

restore/clone 固定 source manifest、读取 lease、候选和复制预留。独立可写盘、私有 config/state 与不可变 RAM hardlink 完整持久后，来源 lease 同事务交给长期 backing。运行前及接管核验全部 writable-private RAM 映射的范围、device/inode/offset，不接受 eager fallback。已运行磁盘不能按旧交付 digest 重建。源 snapshot 目录删除不退休仍被 clone backing 持有的 D+M。

停止目标 restore 保留 generation 链、每代盘与 RAM backing，沿用逻辑 VM/slot。release/discard 核验所有已记录旧/当前/候选实例后才触碰设备；unknown sibling 阻断。捕获 raw、failed candidate、已发布 snapshot 与最后 backing 的退休使用各自原意图和删除证明，不由路径消失推导。

## 网络与数据授权

新实例默认 NIC off，不继承 snapshot 网络授权。Haven 持久保存 desired policy、实例绑定和退休责任；Loom 实装/核验 netns、TAP/veth/nft 与 receipt。direct 顺序为 off → policy → Admin/Workload ready → on → final admission。旧 callback 只能退休原 activation/policy/instance，不得撤销后继实例。

System ready 只证明资源协作；业务 running 还要求 Admin 激活、Workload、lease、settings/fence 与代理接纳。`configure` 的持久 fence 在新 settings 保存前撤权；任何失败保持阻断。secret 真值与注入规则冻结在节点私有 `store.CredentialStore`（不进 SQLite，也不进离线备份），激活与重启重绑均从冻结版本重新解析并仅注入到内存态 egress 管理器；无引用版本在宽限期后由 `internal/gc` 回收。数据 setup 和最终 HTTP Hijack 同属服务关闭与配置撤权的 `dataplane.Connections`。详细协议见 [Sandbox 架构](sandbox-architecture.md)、[网络策略](network-policy.md) 和 [Egress](../internal/egress/README.md)。

## 回收、备份和证据

Haven 构造可信根、可达性、回收候选和持久删除责任；Loom 只处理明确候选。未知引用、损坏根、inspection 失败、开放 FD/mapping 和替换 inode 均保留责任。dry-run 只读检查 fence 和清理状态。未知文件枚举仅用于诊断，不能从名称或当前内容产生回收资格。

离线备份取得同一 writer lock，保存 SQLite 快照和可重新交付的 `credentials/sandboxes/` token 文件（显式排除 `credentials/secrets/` 与出网审计）。旧 schema、缺证明或待审查的恢复目录在 writable startup/effects 前拒绝。review 只授权元数据诊断，不重放 pending、不恢复数据授权、不补 GC witness。

组件 Service/SQLite、Rust transport、原生 OCI、跨 UID capture、宿主网络与 cgroup 策略、guest 镜像与快照恢复、Haven 生命周期分别提供证据。包的行为测试与实现同目录。`integration/workflows` 使用真实 App/SQLite 和注入的宿主效果验证跨服务场景，带 `guest_image` 标签的 guest 启动与恢复测试位于 `integration/`。Go 包使用 `-p=1` 串行调度且生命周期场景仍限四个。生产包不得导入任一 fixture 包；HTTP/管理 controller 也不得反向依赖 `internal/application`。host fixture 不证明 guest boot 或 Linux 隔离；历史通过不挪用到新树。
