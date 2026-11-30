# 030 阶段 3b：供给直接使用镜像与已发布 snapshot — 交付记录

日期：2026-11-29。范围对应 [030 计划](../030-haven-persistence-boundaries.md) 阶段 3 的第二段（20 表 → 17 表）：删除 `templates`/`template_versions`，claim/build/refill 直接使用 image digest、shape 与已发布 snapshot。3c（删除 `pool_slots`、内存预热队列）与阶段 4–5 未开始。承接 [阶段 3a 证据](030-stage-3a-checkpoint-snapshots.md)。

## 交付内容

- **schema（user_version 3→4）**：baseline 删除 `templates`/`template_versions`，共 17 张业务表（另计 goose_db_version）。`sandboxes.template_id` 改为 `image`，`pool_slots` 改为 `(tenant_id, snapshot_id)` 预热键（下一阶段删除整表）。
- **领取只有一个来源**：`claim` 接受 `image`+`shape`（冷启动）或 `snapshot_id`（已发布快照克隆），两者同时出现或都缺失返回 invalid；snapshot 领取自带 manifest 的 shape/image，并先核对 published 入口与 tenant capture 证明。无 image/shape 与未知 image 都映射 404。
- **build 取代模板发布**：公开动作 `build`（`POST /v1/builds`）从 image digest + shape + warmup 构建；`publishBuild` 要求原 capture 成功、scratch release 实际完成，再把 capture snapshot 标为已发布并冻结 `checkpoint/snapshot id` 结果。`template_put`/`template_build` 与模板投影已删除。
- **warm 目标来自部署配置**：`SupplyOptions.WarmTargets []WarmTarget{TenantID, SnapshotID, Target}`，Daemon 以 `--warm-target TENANT/SNAPSHOT=COUNT` 或配置文件 `warm-targets` 提供；`ValidateWarmTargets` 拒绝重复、缺失键与越界目标。`refill` 只接受已发布 snapshot，并要求 `(tenant, snapshot)` 存在配置目标；池满、目标退役与失败 backoff 都从该键判定。
- **池与预热身份**：`pool_slots` 保存 tenant/snapshot 键、原 refill、source generation 与 instance；`ReadyWarm`/`SelectWarm`/`VerifyReadyWarm`/`ObsoleteWarmCandidates` 全部按 `(tenant, snapshot)`，GC 用同一配置列表判定超出目标的 ready row。
- **出生身份**：`ownership.Birth.TemplateID` 改为 `Image`；sandbox birth 由 image+shape 冻结，warm/golden/cold 只改变 `provision_source`。`Checkpoint` 携带来源 `Image`，fork 分支 spec 绑定被捕获 snapshot 的 id。
- **供给文档**：`SupplyInput.Template/Previous` 改为 `Spec ProvisionSpec` + `WarmTarget`；`candidate_resource_id` 为 build 的 scratch sandbox 或 refill 的 `tenant:snapshot` 池键。`SupplyAdmission.ProvisioningTemplate` → `ProvisioningSpec`；`ProvisionRequest.Template` → `Spec`；`machine.FreshRequest.TemplateID` → `Image`+`Shape`。
- **公开面**：删除 `GET/POST /v1/templates`、`POST /v1/templates/:id/build`；新增 `POST /v1/builds`。SDK `PutTemplate`/`Templates` → `Client.Build`；`havenctl template` → `havenctl build`。`types.Template`、`types.Result.Template`、`ManagementResult.TemplateID` 删除。
- **GC**：删除模板 root 家族与 `template`/`checkpoint_binding` holder 白名单；已发布 snapshot 直接作为 root（取消发布后才按使用者、lease、backing 与 inode 证明回收）。snapshot 删除不再查询模板 holder。

## 测试与夹具迁移

- `testfixture.ColdImage`/`ColdShape` 成为测试镜像与容量来源；claim 直接命名它们。
- `GoldenSupplyFixture` 先 build，再以 `--warm-target` 等价选项重开同一 store（`testapp.WarmSnapshot`/`ReopenWithWarmTargets` 辅助），因为预热目标是部署配置而非租户登记。
- 原 `template_test.go` 改为 `build_snapshot_test.go`：build 失败/成功、冷启动回退、snapshot 领取、refill 池占用与失败保留。`TestHavenTemplatePutOwnerAndReplay` 随模板 API 删除。
- warm claim 的首个用例改为 claim 来源契约（双边来源、未知 image、foreign snapshot、snapshot 自带 shape）。
- integration body/SDK 调用改为 image+shape；VM/privileged 场景（`microvm`、`runtime_lifecycle`）改为 build + snapshot 领取，并在 warm tier 通过重启 daemon 下发目标（未运行）。
- `vm-ownership` 的 foreign owner 使用独立的 node-scope 终态 operation，不再依赖模板发布版本。

## 验证

| 命令 | 结果 |
|---|---|
| `just generate-sql` + `python3 -I scripts/check-sql.py` | PASS（30 个生成文件一致） |
| `GOWORK=off go -C haven vet ./...`（含 `-tags=integration`、`-tags=privileged`、`-tags=guest_image` 编译） | 通过 |
| `GOWORK=off go -C haven test ./... -count=1` | 除 image 两条既有原生缺项外全部通过：`merged-oci-erofs-v1` 需 effective UID 0 保 ownership，`security.capability` xattr 需特权 |
| `GOWORK=off go -C haven test -tags=integration ./integration/workflows/ -count=1` | 通过 |
| `GOWORK=off go -C haven test -race ./supply/ ./gc/ ./machine/ ./sandbox/ -count=1` | 逐包通过 |
| `golangci-lint run ./...`（haven） | 0 issues |
| loom/sdk/types/common/tools `vet` + `test` | 通过 |

## 覆盖的阶段 3 验收点

- 冷启动和快照创建使用明确来源：`TestClaimSourceContract`、`TestHavenBuildAndSnapshotClaim`、`TestHavenBuildPublishesSnapshotWithoutReplacingFailures`。
- 暂停时发布与取消发布后仍可唤醒：阶段 3a 证据中的 checkpoint 责任矩阵在本树继续通过。
- 多 fork 共享源、切换快照后仍兑现旧 claim：`integration/workflows` 的 fork/restore 场景通过。
- 预热目标与重启：`refill` 计数、目标退役与 backoff 场景通过；**真实 daemon 重启后重补池的 VM 断言未运行**（`privileged` 材料缺失）。
- 池选择与失败保留：`TestHavenRefillConservesPoolOccupation`、`TestHavenFailedRefillRetainsPoolSlot`、`TestStaleReservationCannotSelectReadySlot`。

## 未运行项

- `just smoke`、required-native 镜像/跨 UID、真实 VM/guest（`privileged`、`guest_image`）验收：本机缺权限与材料，未运行。
- 阶段 3c 的池表删除与内存队列重启清理未实施。

## 后续

- 3c：删除 `pool_slots`；ready 成员放进程内队列，持久归属由 VM/`resource_refs`(warm)/费用行承担；重启后未领取成员按可信清理回收并重补池；取消发布或移除目标走同一回收流程。
- 阶段 4：`resource_refs`/`quota_refs`/`cleanup_intents` 的依赖枚举切换与硬删改造。
- 阶段 5：宿主预算从资源与已接纳 step 复算，删除 `host_capacity_reservations`。
