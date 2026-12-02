# 032 证据：仪式层收敛

## 基线

- 开始前将工作区在制工作（030 阶段 6 hard-delete 收尾，78 文件 +999/-690）独立提交为 `feat(haven): complete 030 stage 6 hard-delete retirement`（3a2c64f），references/substrate 子模块独立提交（58a4693），保证四步重构的 commit 边界干净。
- 基线验证：`just test`，Haven 全绿，除两条已记录在案的原生环境缺项（`image`：eUID 0 ownership 保留、`security.capability` xattr，见 plans/README.md 待完成验收跟踪）。这两个失败在本计划所有验证中保持一致，与本计划无关。

## 提交与验证

每步完成后执行 `GOWORK=off go -C haven test ./... -p=1 -count=1 -timeout=120s`（just test 的 Haven 部分），结果均为全绿 + 上述两条既有缺项：

| 步骤 | commit | 验证 |
|---|---|---|
| 1 execution 锁层 | refactor(haven): replace guard and availability ceremony with stdlib primitives | /tmp/step1-test.log |
| 2 协作者统一 | refactor(haven): unify single-impl ports into machine.SandboxCollaborator（30 文件 +290/-332） | /tmp/step2-test.log |
| 3 recovery registry | refactor(haven): register recovery proof loaders in one map（1 文件 +72/-45） | /tmp/step3-test.log |
| 4 命名词汇表 | refactor(haven): converge workflow file naming vocabulary（含 11 处 git mv 保留历史） | /tmp/step4-test.log |

- 收尾 `just test-race`：Haven 全部 19 个包 `-race` 通过、零 data race 报告，仅同两条既有 image 缺项（/tmp/race.log）。loom/sdk/types/common/tools/protocol/gen 与 cargo 未运行：justfile recipe 在 haven 失败处终止，与基线行为一致；本计划只改 Haven 内部代码，未触及其他模块与协议。
- `just integration` / `test-native` / `smoke` 按计划约定未运行（不改协议、跨服务行为与镜像工具）。

## 与计划的两处偏差（已更新回计划文本）

1. **步骤 2**：从"逐端口收敛为函数字段"升级为彻底重构——10 个端口类型统一为 `machine.SandboxCollaborator`（15 func）+ `machine.SupplyUsage`（2 func），装配收拢为 `sandbox.Collaborator()` / `supply.Usage()` 两个工厂。断言式 authority 接口（StopParentAuthority、SupplyCleanupAuthority、LifecycleParentAuthority）因经 `parent.(X)` type assertion 消费而保留为接口，这是计划原名单之外的发现。
2. **步骤 3**：registry 只覆盖 `internal/recovery` 的 loader 枚举；reconcile 的派发 routes 本就是 app.go 装配的数据驱动列表，未强行共用。

## 明确未做

- `faultPoint` 测试钩子贯穿构造函数签名（改动面大，留作独立事项）。
- sqlc 私有 dbgen 的 `GetStep` ×6 伪重复（需动 sqlc 布局）。
- 服务命名两套风格统一（涉公开符号）。
- `egress/tls.go` 在 HEAD 即未格式化（既有问题，未混入本计划 commit）。
