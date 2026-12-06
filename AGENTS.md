# 工作约束

## 按任务读取

- 跨 Haven/Loom 职责、生命周期或隔离边界变更，先读 [资源架构](docs/architecture.md) 和 [Sandbox 架构](docs/sandbox-architecture.md)。
- 修改资源持久化、快照、GC 或备份时，读 [资源集成契约](docs/engine-integration.md)；修改 OCI/EROFS 时读 [镜像物化](docs/image-materialization.md)，修改 direct 网络时读 [网络策略](docs/network-policy.md)。
- 修改 sandbox 授权、配额、恢复或数据面时，读 [Sandbox 契约](docs/sandbox-api.md)；修改代理或 secret handling 时读 [Egress 契约](internal/egress/README.md)。修改 daemon/CLI 或管理协议时读 [Haven 控制契约](docs/haven-control.md)。
- 修改 guest 或 RPC 时，读 [Guest 契约](guest/README.md) 与 [Protocol](protocol/README.md)。
- 构建与验证从 [README](README.md#build-and-local-verification) 和 `justfile` 选当前入口；原生镜像、跨 UID、宿主策略或 VM 测试先读 [测试输入与 runner 边界](scripts/README.md)，部署条件见 [文档索引](docs/README.md#组件与运行)。

## 持久与安全边界

- **信任私有控制库，严守外部物理边界**：Haven 独占 `0700` 状态目录下的 `0600` SQLite 数据库与 writer lock。控制面不把自身私有 SQLite 当作敌对存储，也不为库内 JSON 字段维护无密钥自证 hash 或启动全表验尸；所有 fail-closed 与完整性校验聚焦在「控制面 DB ↔ 外部物理世界」边界：
  - VMM 进程身份按 PID + start_time + cgroup 核验；探活不确定（`ErrUnknown`）保留现场，不把活 VM 当死 VM 回收。
  - 磁盘镜像与快照产物按 manifest digest、fsync、原子 rename 与 `/proc/PID/maps` COW 映射核验。
  - 资源删除遵循 Tombstone（DB 标记 `deleting`）→ 核验无活跃进程与引用 → 校验路径位于受控根目录内且无 symlink 逃逸 → 幂等 `RemoveAll` → 删行；路径不存在视为已删除。
  - 租户凭据与出网隔离保持强边界：第三方 secret 真值仅存节点私有 `credentials/secrets/`，绝不入 SQLite、备份或 guest；direct 网络遵循 off → policy → on；configure 期间保持 fence 阻断数据面。
- **单对象故障隔离**：单个坏掉的 VM/sandbox 标记为 `quarantined` 并拒绝启动/接管，绝不阻断 daemon 启动或其他租户服务。
- **单写者与最小架构**：写事务统一经 `store.Database.WriteTx` / `store.WithWriteTx`；租户配额与宿主容量直接从活跃资源表聚合，不维护独立的复式账本或通用 DAG 引擎；未发布内部细节直接重整，不增加推断式兼容路径。
- Haven daemon 使用真实 runtime，替身经测试显式注入。测试使用自建私有状态与有归属的资源，保留现有 daemon、`.local-run/` 与真实旧数据库；secret 只经私有输入提供，诊断和文档使用无实际用途的值。
- `references/` 仅作只读机制参考，`third_party/` 的变更按其 provenance 独立评估；普通构建不初始化或修改参考子模块。

## 包边界与导出 API

- 导出面保持最小：包内协作、wire DTO 与已由统一门面装配的子服务保持包私有；导出签名与导出字段只引用导出类型（刻意限制编译期字面量的窄类型除外，如 `errs.InvalidInput`）。
- 端口由消费方定义：手写接口及每个方法用注释说明调用契约，参数用途无法从类型唯一确定时用参数名标明（如 `tenantID`、`sandboxID`、`enabled`）；跨包直接引用归属类型，无状态查询直接提供包级函数。
- 服务构造按 `(state/db, Dependencies, Options)` 组织：运行时依赖与协作服务放入 `Dependencies`，标量限额、标识与测试故障 hook 放入 `Options`；封装底层句柄（如数据库连接、带缓冲连接）时显式转发受控方法，只读共享切片经返回副本的函数暴露。
- 签名保持自解释：3 个以上同类型位置参数或 3 个以上业务返回值封装为具名结构体；单语句查询接收 `store.DBTX`，依赖调用方事务边界的读写接收 `*sql.Tx` 并以 `InTx` 后缀标明。

## 验证与交付

- Go 测试与源码文件对应，`foo.go` 的用例集中到 `foo_test.go`。用例在前，包私有的测试类型、函数和夹具在后。跨服务行为和端到端场景可独立组织，多个测试包共用的夹具才抽到共享包。
- 测试围绕真实行为单元（Service/HTTP/SQLite、Reconciler 收敛、跨 UID 文件系统、guest RPC、Haven 生命周期）设计，避免镜像 helper 实现的独立函数单测，避免使用 SQLite 触发器矩阵或大批量手写篡改 SQL。
- 跨 Go/Rust 的协议变更同时检查 schema、生成绑定与真实 Rust fixture。
- 本机验证先从 [flake.nix](flake.nix) 确认工具链，在默认 dev shell 中运行相应测试。遇到缺工具的 SKIP，先在该环境复跑，再报告仍缺的依赖或权限。
- 原生镜像验证使用 `SANDBOX_REQUIRE_EROFS_TESTS=1`；缺工具、namespace、mapping 或验收材料时报告 BLOCKED/未运行，保持断言与生产资源限制。
- 选择覆盖变更行为的最窄检查，报告实际命令、FAIL/SKIP、缺少的输入与未运行项。用具体验证对象描述结果，如 guest 镜像启动与恢复、宿主网络与 cgroup 策略、Haven 接管存活 VM。历史结果绑定原源码和材料。
- 文档按 [维护边界](docs/README.md#维护边界) 更新，仅维护当前源码对应的真实契约。
