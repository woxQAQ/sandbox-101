# 资源与费用账本

`quota` 的读写函数直接接收调用者的数据库连接或事务，负责两类彼此独立的记录：

- `quota_resources` 保存每个 `(tenant_id, kind, resource_key)` 的当前租户费用。阶段 030-4c 删除 `quota_refs` 后，费用 holder 不再存表：活跃占用、engine 依赖与 cleanup 责任分别由业务行和 `operation_steps` 的冻结输入推导，见 `machine/custody.go`。
- 宿主预算不存表。阶段 030-5 删除 `host_capacity_reservations` 后，节点容量由仍欠宿主空间的业务行求和得出，见 `capacity.go` 与 `queries.sql` 的 `HostUsage`。

`CostIdentity` 固定 tenant、费用类别、resource key 和最初承担费用的 operation，`Cost` 再带 slot/storage 数量。创建和退休均要求恰好一行。跨 tenant 的 CountCost 用于检查全部责任，不能改成只看当前租户而隐藏异常重复归属。

`HostBound` 是一个上界的三维：磁盘 bytes、memory MiB、vCPU。`HostUsage` 在同一读快照内求和下列责任，任何一项都不能被推断为零：

| 责任 | 权威行 | 何时退出 |
|---|---|---|
| 逻辑 VM 运行预算 | `vms.host_bytes`/`host_memory_mib`/`host_vcpus` | `vms.deleted_at` 写入后 |
| 未落地峰值（restore 复制、批量 fork 预测） | `operation_steps.host_*` | step 终态且其 generation 已退休，或责任已在同事务移交给分支行 |
| 捕获/发布峰值 | `snapshots.host_bytes` | snapshot 行退休后 |
| 导入未落地上界（发布后是镜像本体占用） | `images.host_bytes` | 导入意图行被可信清理删除；已发布行长期保留 |
| 已落地层缓存 | `image_caches.host_bytes` | 缓存行软删后 |

这些列是各自冻结输入的 checked copy（与 4b 的 `image_digest` 同类）：写入发生在接纳事务，核验路径用同一上界与冻结输入比对，不另设注册表。落盘只改动拥有该字节的行：层缓存落地时从 `images.host_bytes` 扣除并把同样的物理字节写入新的 `image_caches` 行；restore 的复制峰值仍随 generation 保留，直到该代实际退休。结果未知时原上界继续计入。

`HostUsage` 只供接纳使用，不表示新的 owner，也不授权释放。调用方必须在已持有 writer lock 的接纳事务内读取它：两个并发接纳若读到同一快照就会共用同一份容量。宿主 byte/inode quota 与 cgroup 限制仍是真实使用量的硬保护。

`ChargeWarmSlot` 只把指定出生 operation 的零单位 warm slot 改为一个单位，要求原 storage 为零。`RetireMatchingCost`、`RetireCost`、`RetireCostAtKey` 分别保留原调用点的金额加来源、来源、tenant/kind/key 条件；调用者仍先完成各自证明，不把较窄删除的条件推断为其他路径的授权。holder 交接不再是本包的写入：调用者在同一事务内改变业务行（sandbox 状态、step cleanup、generation backing、source lease 等），再以 `machine.CountCostHolders` 核验精确集合后退休。

`SlotBudget` 定义逻辑 slot 的配额类别和单位值，与物理网络 slot 分开；未交付的 warm 实例可以消耗零单位。持久 JSON 顺序和 tags 保持。

费用与资源可达性不是同一责任：删除费用不会删除业务行，也不能证明外部资源已经回收。推导不出完整 holder 集合（未知 kind、缺 operation、查询失败）时保留费用并要求人工恢复；退休本身仍使用 store.RequireOne，SQL IGNORE 或竞争导致零行时拒绝交接。

跨领域接纳和责任退休由应用核验冻结来源、当前归属及可信效果证据，在同一事务调用配额函数。这里不开额外事务，不持有 runtime、总 Service、guard 或推断式回收策略。
