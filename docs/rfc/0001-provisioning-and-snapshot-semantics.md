# RFC 0001: 统一 Silo 供给路径、暖池与快照语义模型

- **状态**：Accepted（待实施）
- **基线提交**：`b8e736e1`
- **范围**：控制面语义模型、SQLite Schema、`internal/store/snapshot`、`internal/sandbox`、业务 REST API / 管理 UDS、`types` / `sdk` / `siloctl`
- **核心决策**：
  1. 系统自动生成的 `gold-*` 快照对普通租户**完全不可见**，收归节点级基础设施缓存，仅通过本地管理 UDS 运维。
  2. 按镜像认领 `Claim(image, shape)` 采用**三级阶梯降级**：`warm (gold-*) → clone (gold-*) → cold (image)`。
  3. **彻底移除 `Rollback` 能力**，回退状态统一通过不可变的 `Checkpoint → Claim/Fork → Release` 完成。
  4. **允许 Breaking 整理公开 API 与 DTO**：彻底拆清 `Template` 与 `Checkpoint` 资源及路由，拆分单体 `types.Command` 为按操作定型的请求 DTO，移除冗余/泄漏字段，并将 `ProvisionSource` 枚举收敛为 `cold | clone | warm | fork`。

---

## 1. 背景与问题诊断

提交 `b8e736e1` 将暖池索引改为 `(shape, image/snapshot)`、引入一次性系统公共 `gold-*` 快照并抽出了 `internal/store/snapshot`。但新旧模型叠加后，控制面与对外契约中暴露出以下语义冲突：

1. **请求意图（Intent）与执行方式（Execution Tier）混用**：
   - `internal/sandbox/claim.go` 中按镜像认领的路径名为 `claimCold` / `reserveColdClaim`，实际却优先领取暖池 VM，造成“冷启动却走暖池”的措辞与心智冲突。
   - `reserveSnapshotClaim` 将默认 `ProvisionSource` 硬编码为 `"golden"`，导致从租户私有 `ckpt-*` 克隆启动的沙箱也标记为 `provision_source="golden"`，与系统暖池种子 `gold-*` 撞词。
2. **按镜像认领缺少中层回退**：
   - 当前 `reserveColdClaim` 仅实现 `warm → cold` 两级。即使节点已为该 `(image, shape)` 构建好磁盘 `gold-*`，突发流量耗尽暖池后仍会跌回最慢的从零冷启动，未能复用 `gold-*` 做 COW 克隆。
3. **系统暖池基础设施（`gold-*`）泄漏进租户业务视图**：
   - `ListTenantPublishedSnapshots`（`WHERE tenant_id=? OR pool_key<>''`）把系统自动生成的 `gold-*` 暴露到普通租户的 `GET /v1/checkpoints` 列表。租户既未创建也无权删除这些对象，且列表内容随节点是否配置 `--warm-target` 漂移。
4. **`Template` / `Checkpoint` / `Snapshot` 边界混淆与单体 `types.Command` 膨胀**：
   - `POST /v1/builds` 创建模板（`snap-*`）却返回 `types.Checkpoint`；列表、删除、派生全部混挂在 `/v1/checkpoints` 下；`types.Checkpoint` 同时存在恒等的 `ID` 与 `SnapshotID` 且缺少 `Image`；`types.Sandbox` 将未发布的内部休眠快照 ID（`SnapshotID`）暴露给租户。
   - 10 个写端点共用一个 15 字段的 `types.Command`，不同动作对同名字段（如 `TTLSeconds`）赋予不同含义，内部租约收割字段 `LeaseDeadline` 也泄漏到了公开线缆结构中。
5. **原地 `Rollback` 与不可变派生模型冲突**：
   - `POST /v1/sandboxes/:id/rollback` 原地替换运行态 VM，且同时接受本沙箱 checkpoint、模板与 `gold-*`，引入了复杂的原地切换、旧 VM/旧休眠快照回滚清理与异常隔离路径，而 Silo 已具备一等 `Checkpoint` + `Claim`/`Fork`。

---

## 2. 核心设计原则与正交语义模型

本 RFC 将供给与快照体系拆解为**三条互不耦合的正交轴**：

### 2.1 轴一：快照分类（`snapshots.kind` × `published`）

底层存储与数据库表继续统一称为 **`snapshots`**（由 `internal/store/snapshot` 管理不可变 `manifest.json`、封存发布、读者钉扎与磁盘回收），但在领域层严格限定为 **3 种不可变 `kind`**，并正交叠加 **`published ∈ {0, 1}`** 状态：

| `kind` | ID 前缀 | 磁盘路径（`<dataDir>` 下） | `tenant_id` | `source_sandbox_id` | `pool_key` | `published` | 对外定位 | 可进暖池 | 生命周期 |
|---|---|---|---|---|---|---|---|---|---|
| `golden` | `gold-` | `goldens/gold-*` | `''`（系统） | `''` | `<image>/<v>x<m>x<d>`（唯一） | 恒为 `0` | **纯内部暖池基础种子**；租户与管理入口都不可见，没有对外操作面 | 是（`(image, shape)` 暖池唯一种子） | 永不过期（`expires_at=''`）；由暖池目标存在性驱动：目标移除时进入 `deleting` |
| `template` | `tpl-` | `snapshots/tpl-*` | 属主租户（非空） | `''` | `''` | `1`（删除/过期且仍被 pin 时暂降 `0`） | **租户预构建模板**（`POST /v1/templates`，可含 `warmup`） | 是（部署配 `(shape, tpl-*)` 时，仅属主租户可领） | 可选 `ttl_seconds`（0 永不过期）；属主/`root` 可删 |
| `checkpoint` | `ckpt-` | `snapshots/ckpt-*` | 属主租户（非空） | 源 `sandbox_id`（非空） | `''` | `1`：已发布检查点<br>`0`：内部休眠/fork 临时快照或已删除/过期等待解引 | `published=1` 为**租户可见检查点**；`published=0` 为系统内部产物，租户不可见 | **否** | `published=1` 可选 `ttl_seconds`；`published=0` 在 `sandboxes.snapshot_id` 引用归零且无 pin 后由 GC 自动回收 |

**为什么 `checkpoint` 复用 `published` 而不是再拆第 4 种 `kind='internal'`？**
- 保持 `kind`、ID 前缀与磁盘路径**终身不可变**：
  - `Pause` 捕获 `kind='checkpoint', published=0`（`ckpt-*`）；若租户随后对已暂停沙箱调用 `POST /v1/sandboxes/:id/checkpoint`，零唤醒晋升只需在单事务内将 `published` 翻为 `1` 并写入 `expires_at`，无需重命名文件或重写 `manifest.json`。
  - 删除或 TTL 过期时，若仍有暂停沙箱或进程内 pin 引用该快照，只需降级 `published=0` 保留文件，待引用归零后由 GC 回收。
- **`golden` 与未发布内部快照的 GC 边界**：
  - GC **绝不**因为 `published=0` 回收 `kind='golden'`；`golden` 仅在 `state='deleting'` 时由 GC 清理。
  - 只有 `kind IN ('template', 'checkpoint')` 且 `state='ready' AND published=0` 才属于无引用待回收对象。

### 2.2 轴二：供给请求意图（Provision Intent）

对外业务层不再暴露模糊的 `snapshot_id` 概念，租户只与 **Image / Template / Checkpoint / Sandbox** 四类概念交互：

| 业务入口 | 请求来源 | 语义含义 | 内部方法名 |
|---|---|---|---|
| `POST /v1/sandboxes` (`image` + `shape`) | OCI 镜像 | 交付一个基于该镜像与规格的全新干净沙箱（允许等价预热加速） | `claimFromImage` |
| `POST /v1/sandboxes` (`template_id`) | 租户模板 (`tpl-*`) | 交付一个基于该模板的新沙箱（允许命中该模板暖池） | `claimFromTemplate` |
| `POST /v1/sandboxes` (`checkpoint_id`) | 沙箱检查点 (`ckpt-*`) | 交付一个从该检查点状态派生的新沙箱（不走暖池） | `claimFromCheckpoint` |
| `POST /v1/{sandboxes,templates,checkpoints}/:id/fork` | 沙箱 / 模板 / 检查点 | 批量派生 1–32 个同源独立分支（不走暖池） | `Fork` |

### 2.3 轴三：执行路径（`ProvisionSource`）

`Sandbox.ProvisionSource` 严格且只描述**该沙箱的首台物理 VM 是如何产生的**：

| 值 | 常量 | 精确语义 |
|---|---|---|
| `"warm"` | `types.ProvisionWarm` | 从暖池原子领取已运行的未绑定 VM，并执行租户绑定与身份重置（`resetIdentity=true`） |
| `"clone"` | `types.ProvisionClone` | 新分配 VM，从已有不可变快照（系统 `gold-*`、租户 `tpl-*` 或 `ckpt-*`）做 COW 克隆启动并重置身份 |
| `"cold"` | `types.ProvisionCold` | 新分配 VM，从 OCI/EROFS 镜像从零引导内核与 initramfs |
| `"fork"` | `types.ProvisionFork` | 经 `Fork` 批量并发克隆路径创建 |

---

## 3. 供给阶梯降级与暖池契约

### 3.1 完整供给矩阵

| 请求入口 | Tier 1（优先） | Tier 2（中层回退） | Tier 3（兜底） | 备注 |
|---|---|---|---|---|
| `Claim(image, shape)` | `warm`（匹配 `(image, shape)` 的 `gold-*` 暖池 VM） | `clone`（从现成 `gold-*` 做 COW 克隆） | `cold`（从镜像从零冷启动） | **三级阶梯降级**；同步 `Claim` 绝不触发新建 `gold-*` |
| `Claim(template_id)` | `warm`（匹配 `(shape, tpl-*)` 的暖池 VM） | `clone`（从 `tpl-*` 做 COW 克隆） | *无*（不可退回 `cold`） | 模板可能含自定义 `warmup` 状态，不能等价替换为镜像冷启 |
| `Claim(checkpoint_id)` | *跳过暖池* | `clone`（从 `ckpt-*` 做 COW 克隆） | *无* | 检查点属状态特定副本，不进也不走暖池 |
| `Fork(sandbox \| tpl \| ckpt)` | *跳过暖池* | `fork`（COW 克隆 1–32 分支） | *无* | running sandbox 先捕获临时 `checkpoint (published=0)` 再共享克隆 |
| `Resume(paused sandbox)` | *跳过暖池* | 生命周期内替换 VM（克隆内部休眠快照） | *无* | 不改变沙箱原有的 `provision_source` |

### 3.2 `Claim(image, shape)` 三级阶梯降级的竞态与一致性设计

为保证 Tier 2（从 `gold-*` 克隆）在并发管理员删除 `gold-*` 或宿主升级不兼容时既**不发生删盘竞态**、也**不阻断正常交付**，固定以下执行序：

1. **预校验镜像**：调用 `image.LoadVerifiedManifest` 校验 `(image)` 存在且完好。
2. **事务外试探并钉扎 `gold-*`（仅读 + 内存缓存热路径）**：
   - 计算 `poolKey = snapshot.PoolKey(image, shape)`，查询 `GetReadyPoolGolden(poolKey)`（`kind='golden' AND state='ready'`）。
   - 若存在候选 `goldID`：
     - **先调用 `releasePin := s.snapshots.Pin(goldID)`**（消除查行到加 pin 之间的 GC 删盘窗口）；
     - 调用 `s.snapshots.LoadManifest(goldID, gold.ManifestSha256)`（内存缓存命中，无额外磁盘读）；
     - 检查 `manifest.Compatibility == s.backend.Compatibility()` 与 `manifest.Shape == shape && manifest.Image == image`。
     - 若摘要损坏或宿主兼容性不匹配：立即释放 pin、记录告警日志，将候选置空（优雅退化到 Tier 3 `cold`，不让过时/坏掉的 `gold-*` 阻断业务创建）。
3. **单写事务原子预留（`reserveImageClaim`）**：
   - 核验租户配额（`slots: 1, storage_mib: shape.DiskMiB`）。
   - **尝试 Tier 1（`warm`）**：`tryClaimWarmVMByImageInTx` 查找并原子认领匹配 `(image, shape)` 且 `backing_snapshot` 为 `kind='golden' AND state='ready' AND pool_key=?` 的就绪暖池 VM。
     - 命中 → 写入 `sandboxes(provision_source='warm')`，事务外立即释放预留的 `gold-*` pin（未使用），进入 `finalizeClaimedSandbox(resetIdentity=true)`。
   - **尝试 Tier 2（`clone`）**：若 Tier 1 未命中且持有已 pin 的候选 `goldID`：
     - 在**同一写事务内复核** `GetSnapshot(goldID)` 仍满足 `kind='golden' AND state='ready' AND pool_key=poolKey`（防止管理员在加 pin 前一瞬已将其标为 `deleting`）；
     - 若仍 `ready` → `allocateVMInTx(Purpose="sandbox", BackingSnapshotID=goldID)`，写入 `sandboxes(provision_source='clone')`，**保持 pin 直到 `startClonedVM` 完成**，随后 `finalizeClaimedSandbox(resetIdentity=true)`。
   - **回退 Tier 3（`cold`）**：若无可用 `gold-*`（从未配置、已被删或兼容性不匹配）→ 事务外释放 pin（若有），`allocateVMInTx(Purpose="sandbox", BackingSnapshotID="")`，写入 `sandboxes(provision_source='cold')`，事务外执行 `startColdVM` + `finalizeClaimedSandbox(resetIdentity=false)`。
4. **Tier 2 启动期失败处理**：
   - 进入 `startClonedVM` 后若因磁盘/后端异常失败，遵循现有 `rollbackFailedClaim` 标记失败并清理 VM（同 `claimFromTemplate` 语义，不在单次已提交预留事务外做隐式二次分配）。

### 3.3 暖池配置与安全边界

- **配置结构收敛**：`WarmTarget` 由 `{Shape, Image, SnapshotID, Target}` 收敛为 `{Shape, Image, TemplateID, Target}`：
  - YAML/JSON/TOML 字段名：`shape` + `image` **或** `template`（二者互斥），加 `target`。
  - CLI / 环境变量语法：`--warm-target VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT`。
  - `ValidateWarmTargets` 启动前即校验：`image` 必须以 `sha256:` 开头、`template` 必须以 `tpl-` 开头，拒绝 `gold-*` / `ckpt-*` 进入暖池配置。
- **自动构建 `gold-*`**：
  - 仅在后台 `MaintainWarmPool` 处理 `(shape, image)` 目标且 `GetReadyPoolGolden(poolKey)` 无记录时，执行一次 `buildPoolGoldenSnapshot`（临时 `build` VM，`tenant_id=''`，`warmup=""`，`kind='golden'`，`published=0`）。首个维护轮次在 daemon 启动后立即执行，因此“启动即检查、缺失即补建”无需额外的启动路径。
  - **退役同理**：`retireUnwantedGoldens` 扫描 `kind='golden'`，凡是当前 `warm-targets` 已不覆盖的 `pool_key` 先标 `state='deleting'` 再回收（在途 clone 持 pin 时延迟到 GC 完成）。golden 因此是 `warm-targets` 配置的物化缓存，没有独立生命周期。
  - 唯一部分索引 `snapshots_by_pool_key` 防止并发重复构建。
- **租户隔离与配额不变量**：
  - 暖池中未领取 VM 始终满足 `purpose='warm' AND tenant_id='' AND sandbox_id='' AND network_mode='none'`，占用宿主容量预算，不占用租户配额；被认领后立即转入租户名下并计入租户配额。
  - 系统 `gold-*` 占用宿主容量预算（`HostUsage`），不计入任何租户配额。
  - 租户 `tpl-*` 若配置了暖池，仅该 `tpl-*` 的属主租户在调用 `Claim(template_id=tpl-*)` 时能认领对应 warm VM；其他租户无权可见该 `tpl-*`，且按镜像认领仅查询 `kind='golden'`，绝不跨租户泄露。
  - 当某个 `(shape, image)` 目标被从 `warm-targets` 移除后，指向旧 `gold-*` 的 warm VM 立即因 `JOIN snapshots s ... s.state='ready'` 失效而不再被认领并回收，golden 自身在下一轮维护中被退役。重建同一目标即得到一份全新的 `gold-*`（便于宿主升级或根 CA 轮换后刷新种子）。

---

## 4. 移除 Rollback 能力

### 4.1 决策理由

1. **语义冗余且破坏不可变性**：Silo 已有零唤醒 `Checkpoint` 与毫秒级 COW `Claim(checkpoint_id)` / `Fork`，原地修改现有沙箱底层 VM 的 `Rollback` 与“不可变检查点 + 派生新沙箱”的整体心智冲突。
2. **减少控制面脆弱状态转换**：原地替换 VM 涉及冻结数据连接、撤销 egress 代理、保留/清理旧 VM 与旧休眠快照、跨态切换失败恢复等大量复杂分支；移除后，沙箱在其生命周期内只因 `Pause → Resume` 发生休眠态换 VM，其余状态回退全部是创建新沙箱 + 释放旧沙箱。

### 4.2 删除范围清单

- **REST 路由与 Handler**：删除 `POST /v1/sandboxes/:id/rollback`、`(*Services).rollbackSandbox`（`internal/api/http.go`）。
- **线缆类型**：删除 `types.ActionRollback`（`types/types.go`）。
- **领域控制面**：删除 `(*Service).Rollback`、`prepareRollbackTarget`、`commitRollbackSandbox`、`cleanupRollbackArtifacts`、`rollbackTarget`、`rollbackCommitParams`（`internal/sandbox/lifecycle.go`）。
- **SDK 与 CLI**：删除 `(*sdk.Client).Rollback`（`sdk/client.go`）、`siloctl rollback` 子命令（`cmd/siloctl/main.go`、`cmd/siloctl/config.go`）。
- **文档与测试**：清理 `docs/sandbox-api.md`、`docs/sandbox-architecture.md`、`internal/sandbox/README.md`、`README.md`、`README.zh-CN.md` 及 `test/{component,e2e}/` 中针对 Rollback 的用例，保留并强化「Checkpoint → Claim(checkpoint_id) / Fork → Release 旧沙箱」的测试覆盖。

---

## 5. 数据模型与存储契约变更

### 5.1 SQLite Baseline Schema（`internal/migration/000000_baseline.up.sql`）

Silo 当前仍处于 pre-1.0 基线阶段，变更直接收敛在 `000000_baseline.up.sql`：

1. **`snapshots` 表新增显式 `kind` 列**（kind 归属契约由唯一写入口 `reserveCaptureSnapshot` 校验，schema 只保留单列域约束）：

```sql
CREATE TABLE snapshots (
	id TEXT PRIMARY KEY NOT NULL CHECK(id<>''),
	kind TEXT NOT NULL CHECK(kind IN ('golden','template','checkpoint')),
	tenant_id TEXT NOT NULL DEFAULT '',
	source_sandbox_id TEXT NOT NULL DEFAULT '',
	pool_key TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL CHECK(state IN ('capturing','ready','deleting')),
	published INTEGER NOT NULL DEFAULT 0 CHECK(published IN (0,1)),
	raw_dir TEXT NOT NULL DEFAULT '',
	manifest_sha256 TEXT NOT NULL DEFAULT '',
	storage_mib INTEGER NOT NULL DEFAULT 0 CHECK(typeof(storage_mib)='integer' AND storage_mib>=0),
	host_bytes INTEGER NOT NULL DEFAULT 0 CHECK(typeof(host_bytes)='integer' AND host_bytes>=0),
	expires_at TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL CHECK(created_at<>'')
);
CREATE INDEX snapshots_by_tenant_kind ON snapshots(tenant_id, kind) WHERE tenant_id<>'';
CREATE UNIQUE INDEX snapshots_by_pool_key
ON snapshots(pool_key)
WHERE kind='golden' AND state IN ('capturing','ready');
```

2. **`sandboxes` 表更新 `provision_source` 枚举**：

```sql
provision_source TEXT NOT NULL CHECK(provision_source IN ('cold','clone','warm','fork')),
```

3. **核心查询变更（`internal/sandbox/queries.sql`）**：
   - `GetReadyPoolGolden`：`WHERE kind='golden' AND pool_key=? AND state='ready' LIMIT 1`（不再依赖 `published=1`）。
   - `ListPoolGoldens`（供管理 UDS）：`WHERE kind='golden' ORDER BY created_at ASC, id ASC`。
   - `ListTemplates` / `ListTenantTemplates`：限定 `kind='template' AND state='ready' AND published=1`（按租户过滤，不再含 `OR pool_key<>''`）。
   - `ListCheckpoints` / `ListTenantCheckpoints`：限定 `kind='checkpoint' AND state='ready' AND published=1`（按租户过滤，不再含 `template` 或 `golden`）。
   - `ListWarmVMsForTarget`：JOIN `snapshots s` 校验 `s.kind IN ('golden','template') AND s.state='ready' AND (s.kind='golden' OR s.published=1)`。
   - `ListWarmVMsForImageShape`：JOIN `snapshots s` 校验 `s.kind='golden' AND s.state='ready' AND s.pool_key<>''`。
   - `CountWarmVMsByBackingSnapshot`：随 golden 管理接口一并删除。

### 5.2 `internal/store/snapshot` 与宿主发布边界

- **前缀枚举更新**（`internal/store/snapshot/manifest.go`）：
  - `KindGolden Kind = "gold"` → `<dataDir>/goldens/gold-*`
  - `KindTemplate Kind = "tpl"` → `<dataDir>/snapshots/tpl-*`（替代旧 `KindSnapshot = "snap"`）
  - `KindCheckpoint Kind = "ckpt"` → `<dataDir>/snapshots/ckpt-*`
- **发布目标校验同步**（`internal/host/storage/capture_publication_linux.go`）：
  - `snapshots/` 目录仅接受 `tpl-*` 与 `ckpt-*`；
  - `goldens/` 目录仅接受 `gold-*`。
- **`Manifest` 补充 `Kind` 字段**：在 `manifest.json` 中记录 `kind`（`golden` / `template` / `checkpoint`），`LoadManifest` 校对 ID 前缀与 `manifest.Kind` 一致。

---

## 6. 公开 API、DTO、管理面与 CLI 重构设计

### 6.1 业务 REST API 路由对照（`/v1/*`）

| 能力 | 现状路由 | 新路由（本 RFC） | 响应 | 变更类型 |
|---|---|---|---|---|
| 构建模板 | `POST /v1/builds` | `POST /v1/templates` | `201 Template` | Breaking 重命名 |
| 列出模板 | `GET /v1/checkpoints`（混在一起） | `GET /v1/templates` | `200 []Template` | 新增独立路由 |
| 查询模板 | *缺失* | `GET /v1/templates/:id` | `200 Template` | 新增 |
| 删除模板 | `DELETE /v1/checkpoints/:id` | `DELETE /v1/templates/:id` | `204` | 独立路由（仅删 `tpl-*`） |
| 从模板派生 | `POST /v1/checkpoints/:id/fork` | `POST /v1/templates/:id/fork` | `201 ForkDelivery` | 独立路由（仅 fork `tpl-*`） |
| 创建检查点 | `POST /v1/sandboxes/:id/checkpoint` | `POST /v1/sandboxes/:id/checkpoint` | `201 Checkpoint` | 保持（精简请求/响应 DTO） |
| 列出检查点 | `GET /v1/checkpoints`（混入模板与 `gold-*`） | `GET /v1/checkpoints` | `200 []Checkpoint` | 仅返回本租户已发布 `ckpt-*` |
| 查询检查点 | *缺失* | `GET /v1/checkpoints/:id` | `200 Checkpoint` | 新增 |
| 删除检查点 | `DELETE /v1/checkpoints/:id` | `DELETE /v1/checkpoints/:id` | `204` | 仅删 `ckpt-*` |
| 从检查点派生 | `POST /v1/checkpoints/:id/fork` | `POST /v1/checkpoints/:id/fork` | `201 ForkDelivery` | 仅 fork `ckpt-*` |
| 认领沙箱 | `POST /v1/sandboxes`（`image` / `snapshot_id`） | `POST /v1/sandboxes`（`image`+`shape` / `template_id` / `checkpoint_id`） | `201 SandboxDelivery` | Breaking 入参拆分 + 三级降级 |
| 回滚沙箱 | `POST /v1/sandboxes/:id/rollback` | **移除** | — | Breaking 移除 |
| 其余沙箱路由 | `GET/DELETE /v1/sandboxes*`, `configure`, `renew`, `pause`, `resume`, `fork`, `connect`, `preview` | 保持路径不变 | 保持 | 请求 DTO 定型化 |

**租户权限与防枚举规则**：
- `GET/DELETE/POST /v1/templates/:id` 仅查 `kind='template'`；传入 `ckpt-*`、`gold-*` 或其他租户 ID 统一返回 `404 not_found`。
- `GET/DELETE/POST /v1/checkpoints/:id` 仅查 `kind='checkpoint'`；传入 `tpl-*`、`gold-*` 或其他租户 ID 统一返回 `404 not_found`。
- `POST /v1/sandboxes` 传入非法的 `template_id` / `checkpoint_id`（含 `gold-*`、跨类型或跨租户 ID）统一返回 `404 not_found`；未指定来源或同时指定多个来源返回 `400 invalid`。
- `root` 在业务 HTTP 路由携带 `X-Tenant-ID` 时受租户视图约束；不带 `X-Tenant-ID` 调用 `GET /v1/templates` 或 `GET /v1/checkpoints` 时可跨租户列出全部租户模板或租户检查点，但**仍不包含**系统内部 `gold-*`。

### 6.2 定型化请求与响应 DTO（`types/types.go`）

移除单体 `types.Command` 及冗余的 `Action*` 公开请求字段（`Action*` 常量仅在控制面内部用于 `idempotency_keys.action` 维度隔离，或收敛为独立内部常量），改为按操作严格定型的公开请求/响应 DTO：

```go
// ProvisionSource identifies how a sandbox's initial physical VM was provisioned.
const (
	ProvisionCold  = "cold"
	ProvisionClone = "clone"
	ProvisionWarm  = "warm"
	ProvisionFork  = "fork"
)

// CreateTemplateRequest is the request body for POST /v1/templates.
type CreateTemplateRequest struct {
	Image      string `json:"image"`
	Shape      Shape  `json:"shape"`
	Warmup     string `json:"warmup,omitempty"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"` // Optional retention TTL; 0 never expires.
}

// Template is a tenant-owned reusable VM snapshot produced by POST /v1/templates.
type Template struct {
	ID        string     `json:"id"` // tpl-*
	TenantID  string     `json:"tenant_id"`
	Image     string     `json:"image"`
	Shape     Shape      `json:"shape"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// CreateCheckpointRequest is the optional request body for POST /v1/sandboxes/:id/checkpoint.
type CreateCheckpointRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"` // Optional retention TTL; 0 never expires.
}

// Checkpoint is a tenant-owned published point-in-time snapshot of a specific sandbox.
type Checkpoint struct {
	ID        string     `json:"id"`         // ckpt-*
	TenantID  string     `json:"tenant_id"`
	SandboxID string     `json:"sandbox_id"` // Always non-empty.
	Image     string     `json:"image"`
	Shape     Shape      `json:"shape"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// ClaimSandboxRequest is the request body for POST /v1/sandboxes.
// Exactly one of Image, TemplateID, or CheckpointID must be specified.
type ClaimSandboxRequest struct {
	Image              string            `json:"image,omitempty"`
	Shape              *Shape            `json:"shape,omitempty"` // Required with Image; omitted (or exact match) with TemplateID/CheckpointID.
	TemplateID         string            `json:"template_id,omitempty"`
	CheckpointID       string            `json:"checkpoint_id,omitempty"`
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"` // Lease TTL; 0 selects 300s.
	OnExpire           string            `json:"on_expire,omitempty"`   // "kill" (default) or "pause".
	AutoRenew          bool              `json:"auto_renew,omitempty"`
	Env                map[string]string `json:"env,omitempty"`
	Policy             Policy            `json:"policy"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// ConfigureSandboxRequest is the request body for POST /v1/sandboxes/:id/configure.
type ConfigureSandboxRequest struct {
	Env                map[string]string `json:"env,omitempty"`
	Policy             Policy            `json:"policy"`
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}

// RenewSandboxRequest is the optional request body for POST /v1/sandboxes/:id/renew.
type RenewSandboxRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"` // Lease extension; 0 selects 300s.
}

// ForkRequest is the optional request body for POST /v1/{sandboxes,templates,checkpoints}/:id/fork.
type ForkRequest struct {
	Count              int               `json:"count,omitempty"` // 1-32; 0 selects 1.
	TTLSeconds         int64             `json:"ttl_seconds,omitempty"`
	OnExpire           string            `json:"on_expire,omitempty"`
	AutoRenew          bool              `json:"auto_renew,omitempty"`
	Env                map[string]string `json:"env,omitempty"`
	Policy             Policy            `json:"policy"` // Empty inherits source policy when forking a sandbox.
	CredentialsVersion string            `json:"credentials_version,omitempty"`
}
```

**对 `types.Sandbox` 的清理**：
- 移除 `Sandbox.SnapshotID`：该字段此前仅在 `paused` 态暴露内部 `published=0` 休眠快照 ID，属于实现细节泄漏；SQLite `sandboxes.snapshot_id` 与管理面 `QuarantineItem.SnapshotID` 保持不变。
- `Sandbox.ProvisionSource` 使用 `cold | clone | warm | fork`。

### 6.3 Golden 不对外暴露操作面（`internal/sandbox/reconcile_warm_pool.go`）

系统的 `gold-*` 不是租户资源，也不作为节点运维对象暴露：它只是 `warm-targets` 中每个 `(image, shape)` 目标的物化缓存，其存在与否完全由配置推导。因此**不**新增 `ManagementActionGolden` / `GoldenOptions` / `GoldenReport`，也不新增 `siloctl admin golden` 子命令：

- **存在性**：`MaintainWarmPool` 每轮按配置推导期望的 `pool_key` 集合，缺失即构建（`buildPoolGoldenSnapshot`）。
- **退役**：`retireUnwantedGoldens` 退役配置已不覆盖的 `pool_key`：先标 `state='deleting'`（立刻阻断新流量命中），无 pin 时立即删盘删行，有在途 clone pin 时交由后台 GC 完成。
- **可观测性**：golden 的构建与退役通过结构化日志（`silo built one-time warm pool golden snapshot`、`silo retired unused warm pool golden`）暴露，管理面保留 `GET /v1/status` 与 `admin gc`，不引入第二个状态查询入口。
- 由此带来的语义收紧：只有被 `warm-targets` 覆盖的 `(image, shape)` 才有 golden，Tier 2 因此收敛为“暖池配置的克隆加速层”，不再是任何镜像的隐式缓存。

### 6.4 SDK 与 `siloctl` 同步调整

- **`sdk.Client`**（`sdk/client.go`）：
  - `Build` → `CreateTemplate(ctx, key, types.CreateTemplateRequest) (types.Template, error)`
  - 新增 `Templates(ctx)`, `GetTemplate(ctx, id)`, `DeleteTemplate(ctx, id, key)`, `ForkTemplate(ctx, id, key, types.ForkRequest)`
  - 保留并更新 `Checkpoints(ctx)`, 新增 `GetCheckpoint(ctx, id)`, `Checkpoint(ctx, sandboxID, key, types.CreateCheckpointRequest)`, `DeleteCheckpoint(ctx, id, key)`, `ForkCheckpoint(ctx, id, key, types.ForkRequest)`
  - `Claim(ctx, key, types.ClaimSandboxRequest)`、`Configure(ctx, id, key, types.ConfigureSandboxRequest)`、`Renew(ctx, id, key, types.RenewSandboxRequest)`、`Fork(ctx, sandboxID, key, types.ForkRequest)`
  - 移除 `Rollback`
- **`siloctl`**（`cmd/siloctl/`）：
  - 业务子命令：`build` → `create-template`，新增 `templates`、`get-template`、`delete-template`、`fork-template`、`get-checkpoint`；移除 `rollback`；
  - 管理子命令不新增 golden 操作（`types.GoldenOptions` / `GoldenReport` 不引入）。

### 6.5 幂等性键契约

`idempotency_keys` 表结构无需变动，但各写接口的 `idemSpec.Action` 细分为清晰动作标识（如 `claim`、`configure`、`renew`、`pause`、`resume`、`release`、`template_create`、`template_delete`、`checkpoint_create`、`checkpoint_delete`、`fork`），且 `idemSpec.Request` 直接使用归一化后的定型请求结构体（不再因单体 `Command` 携带无关字段而污染请求哈希）。

---

## 7. 实施拆分与验收清单（供后续实现执行）

本 RFC 落地实施建议按以下 4 个阶段串行推进，每阶段保持可编译、测试绿灯：

1. **阶段 A — Schema 与快照存储层**：
   - 更新 `internal/migration/000000_baseline.up.sql`（`snapshots.kind` + `CHECK`、`sandboxes.provision_source` 枚举）与 `internal/sandbox/queries.sql` + `sqlc generate`；
   - 更新 `internal/store/snapshot`（`KindTemplate="tpl"`、`Manifest.Kind`）与 `internal/host/storage/capture_publication_linux.go`。
2. **阶段 B — Sandbox 控制面核心逻辑**：
   - `claim.go`：`claimCold` → `claimFromImage` 并落地 `warm → clone(gold-*) → cold` 三级阶梯降级与 pin-before-reserve 竞态保护；拆分 `claimFromTemplate` 与 `claimFromCheckpoint`；
   - `reconcile_warm_pool.go` / `reconcile_gc.go` / `catalog.go` / `build.go` / `fork.go` / `lifecycle.go`：切换至显式 `kind` 查询，隔离 `gold-*`，以“目标存在即构建、目标消失即退役”实现 golden 生命周期，彻底移除 `Rollback`。
3. **阶段 C — API、DTO、CLI 与 SDK**：
   - 重构 `types/types.go`、`types/management.go`、`internal/api/http.go`、`internal/api/management.go`、`cmd/silo/config.go`、`sdk/client.go`、`cmd/siloctl/*`。
4. **阶段 D — 测试套件与正式契约文档**：
   - 补齐并更新单元/组件/集成/E2E 测试；
   - 同步更新 `docs/sandbox-architecture.md`、`docs/sandbox-api.md`、`docs/architecture.md`、`docs/engine-integration.md`、`docs/silo-control.md`、`internal/sandbox/README.md` 与 `deploy/host/silo.example.yaml`（顺带清除 `vms.generation`、`host_vcpus` 等既有文档漂移）。

### 核心验收矩阵

- **不可见性**：配置 `(shape, image)` 暖池并生成 `gold-*` 后，普通租户与 `root` 在 `GET /v1/templates`、`GET /v1/checkpoints` 均不可见 `gold-*`；租户向 `Claim(template_id/checkpoint_id)`、`Fork`、`Delete` 传入 `gold-*` 一律返回 `404`。
- **三级阶梯降级**：
  - 暖池有余量时 `Claim(image, shape)` 命中 `ProvisionSource="warm"`（零新 VM 启动）；
  - 暖池领空但 `gold-*` 存在时，下一个 `Claim(image, shape)` 命中 `ProvisionSource="clone"`（走 COW 克隆而非冷启）；
  - `gold-*` 不存在、对应目标已从 `warm-targets` 移除、或宿主 `Compatibility` 不匹配时，自动退化到 `ProvisionSource="cold"`；
  - 目标移除后 `MaintainWarmPool` 立即退役其 `gold-*`（先标 `deleting`，无 pin 时即时删盘删行），后续 `Claim(image, shape)` 退化为 `ProvisionSource="cold"`。
- **资源拆分与隔离**：`tpl-*` 仅出现在 `/v1/templates`、`ckpt-*` 仅出现在 `/v1/checkpoints`，跨类型 ID 返回 `404`；暂停沙箱零唤醒 `Checkpoint` 晋升与被引用删除降级均保持 `kind='checkpoint'` 不变；`Sandbox` JSON 不再包含 `snapshot_id`。
- **Rollback 移除**：`POST /v1/sandboxes/:id/rollback` 返回 `404`；所有原 rollback 场景均以 `Checkpoint → Claim(checkpoint_id) / Fork → Release` 验证通过。
- **GC 安全**：`admin gc` 绝不会把 `state='ready' AND published=0` 的 `kind='golden'` 当作未发布内部快照误回收。
