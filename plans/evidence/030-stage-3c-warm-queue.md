# 030 阶段 3c：预热队列移入进程内

## 结果

基线从 17 表降到 16 表（`user_version` 4 → 5），删除 `pool_slots`。可领取的 warm 成员由三份持久事实表达：

- refill supply step：固定 `(tenant_id, snapshot_id)` 键（`operation_steps.candidate_resource_id`）、目标、预算和冻结 spec；
- clone generation：原 refill 的 clone 子操作、source step hash、VM 候选与实例 witness；
- `resource_refs`：`(vm, warm, refill_operation_id)` 表达仍属池的未领取归属。

进程内 `supply.WarmQueue` 只做可领取索引；领取仍在一个 SQLite 事务内重新核验 refill 发布、clone、实例、generation、费用和 warm 引用，然后移除 warm 引用并交接 slot。

## 行为变化

- `LoadPoolReservation` 不再读表，而是从 refill step、clone link 与 warm 引用重建成员并派生状态：`pending`、`cleanup`、`ready`、`selected`；完全退休后返回 `sql.ErrNoRows`。
- `SelectWarm` 先重新加载并逐字段比对成员，再移除 warm 引用；过期实例或已改变成员得到 conflict。
- `publishWarm` 提交后只把成员放入进程内队列；提交前已用 `VerifyReadyWarm` 核验同一事实。cleanup 接纳在同一提交后移除队列索引。
- `CountPoolTarget` 同时统计 ready warm 引用与未终态 refill step，避免两次接纳在首次发布前都看到空池而超发。
- 重启时 `reconcile.recoverWarm` 枚举 warm 引用：仍可核验的已知成员走正常 `supply_cleanup` 接纳，已归 claim 的成员（warm 引用已移除）按其冻结步骤接续；未知成员保留预算并记录告警。补池随后从节点配置与持久身份继续。
- 取消发布快照或目标不再配置时，`ObsoleteWarmCandidates` 从 warm 引用枚举成员并交给同一 supply cleanup 路径；未发布快照不再算作目标匹配。
- 失败 refill 的清理责任来自 failed supply step 与 `cleanup_intents`，不再依赖池位行；`pool_slots` 的所有状态迁移与 CAS 一并删除。

## 验证

在 `/home/woxQAQ/sandbox-101` 默认 dev shell 执行：

```bash
just generate-sql
python3 -I scripts/check-sql.py
GOWORK=off go -C haven vet ./...
GOWORK=off go -C haven vet -tags=integration ./...
GOWORK=off go -C haven vet -tags=privileged ./...
GOWORK=off go -C haven vet -tags=guest_image ./...
GOWORK=off go -C haven test ./...
GOWORK=off go -C haven test -tags=integration ./integration/workflows/
GOWORK=off go -C haven test -race ./supply/... ./gc/... ./machine/... ./sandbox/...
GOWORK=off go -C haven golangci-lint run ./...
```

- `check-sql.py`：30 个 generated 文件与 pinned generator 一致；基线 16 张业务表。
- 普通套件：除 image 包两个既有原生权限失败外全部通过。两个失败为 `TestHavenActualOCIImportPublishesSingleCatalog/merged-oci-erofs-v1`（需要 effective UID 0 保留 ownership）与 `TestActualSharedOCIHardlinksAndMetadata`（缺 `security.capability` xattr），本次未运行 required-native 门禁。
- integration workflows：通过（60.7s 的完整运行之后新增 `TestHavenRestartRetiresUnclaimedWarmMember` 并单独通过 4.0s）。该用例覆盖重启后已知未领取成员被可信清理、`LoadPoolReservation` 返回 `sql.ErrNoRows` 且配置目标重新补到 1 条。`go test -tags=integration ./integration/...` 的顶层包失败全部是 `SANDBOX_AGENT_FIXTURE is required; run just integration`，属未提供 Rust fixture 的既有前置条件。
- 定向 `-race`：supply、gc、machine 通过。sandbox 在并行 race 下先后出现 `TestHavenForkBatchCompensatesFailedBirth` 与 `TestHavenResumeActivationHandoffRejectsSQL` 的 15s deadline，各自单独 `-count=3` 通过（16.6s、62.3s），按 CPU 争用处理；失败运行未改写断言。
- `golangci-lint run ./...`：0 issues。
- `just smoke` 与真实 VM/跨 UID 验收未运行：当前主机缺 effective UID 0、`security.capability` 与 guest 镜像材料。未将 SKIP 或未运行项记为通过。
