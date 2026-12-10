# Sandbox 架构

Silo 将 VM 与快照资源编排为租户独占、可领取、休眠、分支和释放的环境。业务实体与物理资源共享唯一 SQLite；`internal/host` 只执行明确宿主效果。当前范围为单宿主。

## 核心实体

| 实体 | 职责与状态 |
|---|---|
| `sandboxes` | 租户可见逻辑环境，保存归属、生命周期状态（`provisioning`/`running`/`paused`/`failed`/`deleting`/`terminated`/`quarantined`）、当前 `vm_id` 或 `snapshot_id`、租约与配置（`settings`、`config_revision`、`fenced`） |
| `vms` | 逻辑物理 VM 与单调 `generation`（`creating`/`running`/`stopped`/`deleting`/`quarantined`），承载槽位、目录、运行预算、RAM COW backing 与 direct 策略；每次 `resume`/`rollback` 分配新 VM 并将旧 VM 标 `deleting` 回收 |
| `snapshots` | 统一承载 published checkpoint / golden snapshot 与内部 sleep / fork 快照（`capturing`/`ready`/`deleting`，可选 `expires_at` 过期时间） |
| `images` / `image_caches` | 已导入的 OCI/EROFS 镜像与可复用层缓存 |

## 供给、生命周期与分支

- **Cold / Golden / Warm 供给**：
  - `cold`：基于已发布 `image_digest` + `shape` 优先按 `(image_digest, shape)` 命中系统公共 golden 热池（命中后绑定租户并重置客体身份），未命中时冷启创建 VM 并执行 Control 激活。
  - `golden`：对已发布 `snapshot_id` 持有内存 `SnapshotPins`，拷贝独立盘并 hardlink RAM，启动并激活后登记 `vms.backing_snapshot_id`。快照权限归属发布者（谁发的归谁，仅发布者与 `root` 可见/可删除）；热池为 `(image, shape)` 首次补池自动构建的系统 golden snapshot（`tenant_id=''` 且 `source_sandbox_id=''`）对所有租户公共可读/可认领（仅 `root` 可删除）。
  - `warm`：部署配置通过 `warm-targets` 指定 `(shape, image)` 或 `(shape, snapshot)` 目标数。对于 `(shape, image)` 热键，首次 `MaintainWarmPool` 自动执行一次性构建生成唯一系统公共 golden snapshot（`snapshots_by_pool_key` 唯一索引保障不重复构建），后续所有补池均从该 golden 克隆；后台维护器预先克隆未领取的 warm VM（`backing_snapshot_id` 非空、`tenant_id` 与 `sandbox_id` 为空，NIC off，不接触租户凭据）。冷启动按 `(image_digest, shape)` 仅命中公共 golden 热池，显式模板认领按 `(shape, snapshot)` 命中；`fork` 与私有 `checkpoint` 不走热池。
- **Build**：创建临时 VM 执行 warmup 命令与 `prepare_template`，capture 产出的 snapshot 标为 `published=1`，回收临时 VM 后返回 `Checkpoint`。build 期间网络保持 off。
- **Pause / Resume**：
  - `pause`：撤销活跃数据连接与代理，pause CH 并捕获完整 sleep snapshot（`published=0`），将原 VM 标 `deleting` 停止清理，sandbox 进入 `paused` 并记录 `snapshot_id`。捕获失败保留原运行态。
  - `resume`（显式或 dataplane 透明唤醒）：基于 `snapshot_id` 克隆启动新 VM 并激活最新 settings/policy，切换 sandbox 至 `running` 后将内部 sleep snapshot 标记清理（若新 VM 仍持有 RAM backing，snapshot 在最后 backing 释放前保留）。
- **Checkpoint / Rollback / Fork**：
  - `checkpoint`：running 源捕获新 snapshot 并设 `published=1`；paused 源直接将现有 sleep snapshot 设 `published=1` 而不唤醒（重复发布未过期 checkpoint 遵循单调不缩短寿命策略）。`checkpoint` 与 `build` 均支持可选请求级 `ttl_seconds`（0 永不过期），过期快照在读路径即时不可见，由后台 GC 在引用归零后自动回收（仍有 paused 沙箱或 `SnapshotPins` 引用时先降级 `published=0` 保留文件），`MaintainWarmPool` 同步淘汰过期目标对应的 warm VM。
  - `rollback`：基于目标 checkpoint 克隆启动并激活新 VM，原子切换 `sandboxes.vm_id` 与 lease，旧 VM 标 `deleting` 回收。
  - `fork`：接受 running/paused sandbox 或 checkpoint，支持 1–32 分支。running 源先捕获一次共享内部快照；先在单事务原子预留整批租户配额、宿主容量与资源行，再在节点级有界并发信号量下并发克隆启动与激活各分支（默认继承 source policy，不继承 env，通过 Control 门户重置身份与 env），全部就绪后在单事务原子切换至 `running`。任一分支失败立即取消其余分支，等待在途分支退出后统一撤销绑定、标 `deleting` 并清理回收。
- **Release**：撤销连接与代理，将 sandbox 标 `terminated`、关联 VM 标 `deleting`，同步或由 Reconciler 清理物理资源。

## 配额与容量

- **租户配额**：直接由活跃 `sandboxes`（非 `terminated`）与在途 build VM（`purpose='build'` 且非 `deleting`）的计数与磁盘，加上活跃 `snapshots`（非 `deleting`）的 `storage_mib` 聚合；同一 snapshot 主键唯一，天然去重。
- **宿主容量**：由 `vms`、`snapshots`、`images`、`image_caches` 的 `host_bytes`/`host_memory_mib`/`host_vcpus` 求和，叠加磁盘 `safety_bytes` 余量做准入检查。

## 配置、数据接纳与出网

- `configure` 先将 `fenced=1` 并撤销旧数据连接与代理，再完成实例与代理重配；任一步骤失败保持 `fenced=1` 阻断数据面，只有后续成功的 `configure` 清除 fence 并递增 `config_revision`。
- dataplane `AdmitData` 在 sandbox 锁保护下合并透明 resume、核验未 fence 与有效租约、核验 CH 存活与网络状态、在配置锁内复核 `config_revision` 与进程 `epoch` 后登记连接；`auto_renew` 刷新 deadline 并递增 `config_revision`。
- 双门户（Control 2046 / Workload 2048）、egress 宿主代理注入（secret 真值仅存私有 `credentials/secrets/`）、direct IPv4 CIDR/flow 策略与签名 Preview 均保持既有安全边界，详见 [Sandbox API](sandbox-api.md) 与 [Egress](../internal/egress/README.md)。
