# Sandbox 架构

Silo 将 VM 与快照资源编排为租户独占、可领取、休眠、分支和释放的环境。业务实体与物理资源共享唯一 SQLite；`internal/host` 只执行明确宿主效果。当前范围为单宿主。

## 核心实体

| 实体 | 职责与状态 |
|---|---|
| `sandboxes` | 租户可见逻辑环境，保存归属、生命周期状态（`provisioning`/`running`/`paused`/`failed`/`deleting`/`terminated`/`quarantined`）、当前 `vm_id`（paused 时记录内部休眠快照）、租约与配置（`settings`、`config_revision`、`fenced`）；公开投影不暴露内部休眠快照 ID |
| `vms` | 逻辑物理 VM 与单调 `generation`（`creating`/`running`/`stopped`/`deleting`/`quarantined`），承载槽位、目录、运行预算、RAM COW backing 与 direct 策略；每次 `resume` 及 clone/fork 领取分配新 VM 并将旧 VM 标 `deleting` 回收 |
| `snapshots` | 单表承载三类快照，由 `kind` 区分：`golden`（系统暖池快照，租户不可见）、`template`（租户模板 `tpl-*`）、`checkpoint`（租户检查点 `ckpt-*`，含内部休眠/fork 快照）；状态 `capturing`/`ready`/`deleting`，可选 `expires_at` 过期时间；schema CHECK 只承担单列域约束，跨列的 kind 归属契约由唯一写入口（`validateCaptureParams`）与 `kind`/ID 前缀/manifest `kind` 三方交叉校验保证 |
| `images` / `image_caches` | 已导入的 OCI/EROFS 镜像与可复用层缓存 |

## 供给、生命周期与分支

- **三种供给来源**（`Claim(image, shape)` / `Claim(template_id)` / `Claim(checkpoint_id)`）：
  - **三级降级 `warm → clone(golden) → cold`**：`Claim(image, shape)` 先按 `(image_digest, shape)` 认领未领取的 warm VM；未命中则对同键系统 golden（`kind='golden'`，`pool_key`）做 COW clone；仍无 golden 才冷启创建 VM 并执行 Control 激活，随后由暖池维护器为该键一次性补建 golden。整个选择在单写事务内二次确认 golden 仍 `ready`，避免与并发 GC/删除竞态。
  - `golden`：`tenant_id=''`、`source_sandbox_id=''`、`published=0`、`pool_key` 唯一，磁盘位于 `<DataDir>/goldens/gold-*`。**golden 是暖池配置的物化缓存，不是对外资源**：没有独立的 HTTP/UDS 操作面，`warm-targets` 中某个 `(image, shape)` 目标存在即由后台维护器一次性构建，目标被删除即自动退役（先标 `state='deleting'` 再回收，被在途 clone 钉扎 `SnapshotPins` 时保留文件直至 pin 释放）；对租户同样完全不可见，不出现在任何列表，`GET`/`DELETE`/`Fork`/`Claim` 传 `gold-*` 一律 404。
  - `template`：`POST /v1/templates` 创建临时 VM 执行 warmup 与 `prepare_template`，capture 产出 `kind='template'`、`tpl-*`、`published=1`，回收临时 VM 后返回 `Template`；构建期间网络保持 off。`Claim(template_id)` 可命中该模板的 warm VM，否则 clone 模板，**没有冷启动兜底**（模板可能携带任意 warmup 状态）。
  - `checkpoint`：`Claim(checkpoint_id)` / `ForkCheckpoint` 始终 clone `ckpt-*`，从不使用暖池，也没有冷启动兜底。
  - `warm`：部署配置通过 `warm-targets` 指定 `(shape, image)` 或 `(shape, template)` 目标数；`gold-*` 与 `ckpt-*` 作为 warm 目标在配置校验期即被拒绝。后台维护器预先克隆未领取的 warm VM（`backing_snapshot_id` 非空、`tenant_id` 与 `sandbox_id` 为空，NIC off，不接触租户凭据），目标数变更或 golden 过期/删除时退役多余 warm VM。
- **Pause / Resume**：
  - `pause`：撤销活跃数据连接与代理，pause CH 并捕获完整 sleep snapshot（`published=0`），将原 VM 标 `deleting` 停止清理，sandbox 进入 `paused` 并记录 `snapshot_id`。捕获失败保留原运行态。
  - `resume`（显式或 dataplane 透明唤醒）：基于 `snapshot_id` 克隆启动新 VM 并激活最新 settings/policy，切换 sandbox 至 `running` 后将内部 sleep snapshot 标记清理（若新 VM 仍持有 RAM backing，snapshot 在最后 backing 释放前保留）。
- **Checkpoint / Fork**：
  - `checkpoint`：running 源捕获新 `ckpt-*` 并设 `published=1`；paused 源直接将现有内部休眠快照设 `published=1` 而不唤醒（重复发布未过期 checkpoint 遵循单调不缩短寿命策略）。`checkpoint` 与 `POST /v1/templates` 均支持可选请求级 `ttl_seconds`（0 永不过期），过期快照在读路径即时不可见，由后台 GC 在引用归零后自动回收（仍有 paused 沙箱或 `SnapshotPins` 引用时先降级 `published=0` 保留文件），`MaintainWarmPool` 同步淘汰过期模板目标对应的 warm VM。
  - **不存在原地 `rollback`**：回退状态统一通过不可变的 `Checkpoint → Claim(checkpoint_id)` 或 `Fork` 派生新 sandbox，再 `Release` 旧 sandbox 完成；`POST /v1/sandboxes/:id/rollback` 已移除（404）。
  - `fork`：接受 running/paused sandbox、template 或 checkpoint，支持 1–32 分支。running 源先捕获一次共享内部快照；先在单事务原子预留整批租户配额、宿主容量与资源行，再在节点级有界并发信号量下并发克隆启动与激活各分支（默认继承 source policy，不继承 env，通过 Control 门户重置身份与 env），全部就绪后在单事务原子切换至 `running`。任一分支失败立即取消其余分支，等待在途分支退出后统一撤销绑定、标 `deleting` 并清理回收。
- **Release**：撤销连接与代理，将 sandbox 标 `terminated`、关联 VM 标 `deleting`，同步或由 Reconciler 清理物理资源。

## 配额与容量

- **租户配额**：直接由活跃 `sandboxes`（非 `terminated`）与在途 build VM（`purpose='build'` 且非 `deleting`）的计数与磁盘，加上活跃 `snapshots`（非 `deleting`）的 `storage_mib` 聚合；同一 snapshot 主键唯一，天然去重。
- **宿主容量**：由 `vms`、`snapshots`、`images`、`image_caches` 的 `host_bytes`/`host_memory_mib`/`host_vcpus` 求和，叠加磁盘 `safety_bytes` 余量做准入检查。

## 配置、数据接纳与出网

- `configure` 先将 `fenced=1` 并撤销旧数据连接与代理，再完成实例与代理重配；任一步骤失败保持 `fenced=1` 阻断数据面，只有后续成功的 `configure` 清除 fence 并递增 `config_revision`。
- dataplane `AdmitData` 在 sandbox 锁保护下合并透明 resume、核验未 fence 与有效租约、核验 CH 存活与网络状态、在配置锁内复核 `config_revision` 与进程 `epoch` 后登记连接；`auto_renew` 刷新 deadline 并递增 `config_revision`。
- 双门户（Control 2046 / Workload 2048）、egress 宿主代理注入（secret 真值仅存私有 `credentials/secrets/`）、direct IPv4 CIDR/flow 策略与签名 Preview 均保持既有安全边界，详见 [Sandbox API](sandbox-api.md) 与 [Egress](../internal/egress/README.md)。
