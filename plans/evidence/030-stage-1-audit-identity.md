# 030 阶段 1：审计与按用途替换节点签名 — 交付记录

日期：2026-11-29。范围对应 [030 计划](../030-haven-persistence-boundaries.md) 的阶段 1（28 表）。

## 交付内容

- **schema**：baseline 移除 `journal` 与 `node_key_fingerprint`，`operations.request_mac` 替换为结构化 `caller_role`（CHECK 约束 `''|root|tenant|sandbox`），`sandboxes` 新增 `token_digest` 与部分唯一索引。`store.Version` 0→1；空库在初始化事务内写入 user_version，v0 旧布局启动直接拒绝并保留现场。
- **审计**：新包 `haven/audit` 实现节点私有 JSONL 日志（`<state>/audit/audit.jsonl`）：进程内锁串行追加、按大小轮转、归档 chmod 0400、发布新段同步父目录、重启只截断未完成尾部、完整行损坏报告 manual recovery（依赖审计的注入走 503）。`dataplane.Audits` 保留数据面接纳、业务互斥与关闭保护。轮转上限由部署配置 `audit-max-bytes`（默认 16 MiB）。
- **Sandbox token**：新包 `haven/credentials` 持有节点私有凭据目录；交付前 `EnsureSandboxToken` 排他写入高熵 token 并同步文件与目录，冻结交付事务登记唯一 `token_digest`。鉴权以摘要查找唯一 Sandbox（terminated 仅限历史查询）。已提交摘要对应的 token 缺失或文件不符时拒绝交付，不补发不同值。
- **Preview 与绑定**：Preview URL 改用进程启动时生成的临时 HMAC 密钥；出网绑定指纹与 preview 连接池键改为确定性编码（`sandbox.BindingFingerprint` / `PreviewPoolKey`），重启后可复算。
- **出网凭据**：新入口 `POST /v1/credentials` 创建不可变凭据版本（真值存节点私有凭据目录，租户作用域）；claim/configure 请求以 `credentials_version` + 注入描述符引用，inline 真值在 `SplitEnv` 拒绝。激活从冻结版本解析真值进内存；重启后重绑（`waitRestartBinding`）按冻结版本重新解析，不再要求显式重供。幂等匹配比较冻结请求、调用者角色与凭据版本；`request_mac` 及 `RecordCommandMAC`/`CommandMAC` 全部移除，`Monitor.authorized` 与 publication 资格改读 `caller_role`。
- **请求文档双副本**：公开视图保持原行为——展示工作流补全后的实际生效参数（如 fork 继承源 sandbox 的 policy、template_put 补全 owner）；幂等重试对比冻结的 `submitted` 原始提交副本。两者在同一冻结文档内，无 schema 变更。评审确认：用户选择保持原展示行为。
- **备份**：format 3→4。备份组件为 `haven.db` + `credentials/` 全部文件；备份前按 DB 摘要核验 token 文件，恢复与 review 复核同一对记录。审计不进入控制面备份。

## 验证

| 命令 | 结果 |
|---|---|
| `just generate-sql` + `python3 -I scripts/check-sql.py` | PASS，30 个 sqlc 文件与固定生成器一致 |
| `GOWORK=off go -C haven test ./...` | 全部通过，除 image 包两条既有原生环境缺项（`TestHavenActualOCIImportPublishesSingleCatalog`、`TestActualSharedOCIHardlinksAndMetadata`，要求 effective UID 0 / erofs 材料，与 029 记录一致，非本次引入） |
| `GOWORK=off go -C haven test -race ./store/... ./credentials/... ./audit/... ./authorization/... ./operation/... ./dataplane/... ./supply/... ./sandbox/... ./api/ ./internal/application/` | 通过（sandbox race 65.7s，0 fail） |
| `go -C <module> vet ./...`（haven/loom/sdk/types/common/tools） | 通过 |
| `GOWORK=off go -C <module> test ./...`（loom/sdk/types/common/tools） | 通过 |
| `just integration`（需 Rust unix fixture） | 未运行：本会话未构建 fixture，BLOCKED 报告 |

## 覆盖的阶段 1 验收点

- 注入先同步落盘、失败 503 且无上游请求：egress 包既有契约测试保持不变。
- 轮转与重启恢复、损坏尾部：`haven/audit` 单元测试（轮转归档只读、重启不复用段名、未完成尾截断、完整行损坏拒绝打开）。
- 凭据文件写入后事务失败/重启续跑：`EnsureSandboxToken` 语义测试（未提交文件复用、已提交缺失拒补发、文件不符 manual recovery）+ 备份恢复交付（`integration/workflows/backup_test.go`）。
- 历史 token 重放：`authorization/authentication_test.go`（terminated 仅 AuthenticateOperation 可达）。
- 重启后重新签发 Preview：进程密钥重启失效（preview URL 仅进程内有效，凭据重启后经版本解析）；未新增专项测试，行为由 `newProcessKey` 的进程内构造保证。
- 同键异版本冲突：`sandbox/activation_test.go`（TestHavenSecretRestart 新配置走新 operation）与 `api/http_test.go`（同键换版本 409）。
- 离线备份与 review：`integration/workflows/backup_test.go`（恢复后凭据交付 + review 拒绝新效果）。

## 未运行项

- `just integration`、`just smoke`：需要 Rust fixture/真实 daemon 入口，本会话未运行。
- 原生镜像与跨 UID 验收：沿用既有 required-native 门禁缺项，未复跑。
