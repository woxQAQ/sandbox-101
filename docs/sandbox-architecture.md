# Sandbox 架构

Silo 在单宿主上用 SQLite 管理租户资源和物理状态。`internal/sandbox` 负责接纳、配额和生命周期，`internal/host` 执行 VM 与文件操作。资源契约见 [Sandbox API](sandbox-api.md)，设计依据见 [RFC 0002](rfc/0002-clarify-domain-model.md)。

## 身份与持久引用

```mermaid
flowchart LR
    I[Image + Shape] -->|可选 Warmup| T[Template]
    I -->|暖池维护| B[BootCache]
    S[Sandbox] -->|保存时间点| C[Checkpoint]
    S -->|暂停期间| P[Snapshot]
    C --> P
    B --> P
    T --> P
    F[运行中 Fork] -.->|临时 Pin| P
    P -->|Clone| V[VM]
    V -->|绑定| S
```

图中节点表示类型。每个 Snapshot 只有一个计费归属。系统缓存与租户捕获彼此隔离。不同租户也不能共享同一份私有捕获。

| 表 | 身份与生命周期 |
|---|---|
| `sandboxes` | 执行环境保存租户、租约、配置和首次 `provision_source`。运行时绑定 `vm_id`，暂停时持有 `suspended_snapshot_id`。 |
| `templates` | 租户构建的 `tpl-*`，带独立创建时间和 TTL。构建 VM 在网络关闭时执行可选 warmup 和 `prepare_template`。 |
| `checkpoints` | `ckpt-*` 保存 `source_sandbox_id` 作为来源记录。删除源 Sandbox 不影响检查点。 |
| `boot_caches` | 按镜像摘要与规格维护的节点缓存，指向系统捕获。无租户路由。 |
| `snapshots` | 不可变 VM 状态，经历 `capturing → ready → deleting`。所有捕获统一存放在 `<DataDir>/snapshots/snap-*`，详见[存储契约](engine-integration.md)。 |
| `vms` | 运行实例、槽位、目录、宿主预算与网络策略。`backing_snapshot_id` 记录启动来源，独立内存硬链接保证快照清盘后 VM 仍可运行。 |

## 供给与接纳

| 操作 | VM 获取方式 | 创建记录 |
|---|---|---|
| Claim Image | 认领匹配的暖 VM → 克隆 BootCache → 冷启 | `warm`、`clone` 或 `cold` |
| Claim Template | 认领该模板的暖 VM → 克隆模板 | `warm` 或 `clone` |
| Claim Checkpoint | 克隆精确时间点 | `clone` |
| Fork | 从同一捕获克隆 1–32 个分支 | `fork` |
| Resume | 克隆休眠状态，保留 Sandbox 身份 | 保持首次记录 |

预读时先在串行写事务中核对引用并取得 Pin，再于事务外校验 manifest。预留 VM 或整批分支的写事务复核来源、租户、TTL、摘要和实际 backing。降级只发生在预留阶段。分配提交后若启动失败，清理该次分配。已接纳的克隆可在删除后继续读到 Pin 释放。

`MaintainWarmPool` 根据 `warm-targets` 维护镜像或模板目标。未领取的 VM 没有租户、Sandbox 或租户凭据。维护器从磁盘校验缓存，按旧映射条件移除损坏的条目并退役相关暖 VM，再补建仍需要的缓存。临时 I/O 错误只暂停使用。Claim 不构建缓存。暖 VM 启动完成时还会复核来源。

## 暂停、检查点与分支

- Pause 在捕获转为 `ready` 时一并写入休眠引用和旧 VM 的删除标记。提交后撤销连接与代理，清理旧 VM。
- Resume 启动新 VM 并激活最新配置，完成读取后释放自身 Pin。在同一事务内提交新绑定、清除休眠引用和检查回收条件。失败保留原引用。数据面透明唤醒沿用此路径。
- 运行中创建 Checkpoint 捕获一次。暂停中每次独立创建只新增一个检查点，复用休眠状态。各自从创建时计算 TTL，0 表示永不过期。恢复历史状态通过 Claim 或 Fork 派生新 Sandbox。
- Fork 从运行中 Sandbox 临时捕获一次，暂停时直接复用休眠引用。模板和检查点按业务 ID 解析。分支默认继承源网络策略，重置身份和环境变量。节点限制并发启动数，全部就绪后整批提交。任一失败则取消剩余工作、等待在途分支退出并统一回收。
- Release 撤销连接和代理，将 Sandbox 标为 `terminated`，解除休眠引用并清理 VM。

## 计费与回收

租户按活跃 Sandbox、在途构建 VM 的槽位与磁盘，加上非 `deleting` 的租户 Snapshot 存储计费。多条引用只计算一次捕获。宿主容量还包括系统缓存、镜像和 VM 的预算以及磁盘安全余量。

解除引用时在同一事务内复核四类持久引用及 Pin。前台同时移除该产物上已过期的业务行。最后一个引用解除且无 Pin 时立即标记 `deleting` 并释放租户额度，提交后尝试清盘。仍有 Pin 时由 GC 重查。启动时将中断的捕获和无引用的 `ready` 残留标为 `deleting`。

GC 按待删 VM、过期模板或检查点、物理快照的顺序共享候选预算，默认 64、上限 1024。`dry_run` 模拟选中引用的删除，分别报告业务 ID 与物理 ID。标记 `deleting` 后仍须成功清盘和删行才计入物理回收。

## 配置与数据接纳

`configure` 先设置 `fenced=1` 并撤销旧连接和代理，再重配实例与代理。成功后清除 fence 并递增 `config_revision`。数据面在锁内核验租约、运行状态、网络策略、配置版本和进程 epoch 后登记连接。`auto_renew` 刷新 deadline 并递增配置版本。出网策略和凭据隔离见 [Egress](../internal/egress/README.md)。
