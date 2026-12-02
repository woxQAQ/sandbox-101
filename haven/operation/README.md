# Operation 身份与冻结协议

operation 保存 operation 的公共身份、幂等、终态、通用链接头及 publication/recovery 协议。业务资格与 step/cleanup/deletion 行族查询属于 image、machine、supply、sandbox、gc 各自的私有 sqlc；相同物理表不代表共享业务写权限。

HTTP 严格解码 `types.Command`。`NewIntent` 复制公开字段，宿主恢复与配置工作流可另外设置 `ObservedGeneration`。新 key 的原始命令先校验环境变量。host-only 或带注入描述的变量只能提交空值，凭据真值由节点私有凭据版本提供。

`operation.New` 接收数据库连接，`operation.NewInTx` 接收工作流拥有的事务。`Repository.RecordAdmission` 把新操作写为 `pending`，在同一事务保存作用域、幂等 key、调用者角色、原请求和初始结果。租户命令的 `RetryIdentity.Existing` 先按作用域和 key 查找并核验权限，再比较调用者角色与冻结的提交参数，包括凭据版本和注入描述。工作流应用默认值或继承设置时，`Request.Submitted` 保留原始参数供重试比较；省略该字段时使用 `Request.Command`。写入与读取均要求 `Submitted.Action` 与 `Command.Action` 一致。资源操作可单独记录物理动作，例如快照领取的公开命令是 `claim`，`Request.Action` 是 `clone`。

`AcceptedCommand` 读取接纳时冻结的公开命令。`LoadTerminalView` 在同一读事务中组合原请求、类型化结果、当时的资源字段与已发布 snapshot，并核对终态提交时记录的响应摘要。`Monitor` 提供通用状态与等待，`sandbox.OperationViews.Get` 按调用者权限返回 operation 视图。

`Request.Action` 与 `Request.Command.Action` 是两套词表。`Request.kind()` 按形状区分五种请求：`command` 时 `Action` 就是公开动作并被强制等于 `Command.Action`；`resource` 时 `Action` 是物理动作，没有公开命令；`resource_command` 时物理动作服务一条公开命令，例如快照领取的公开命令是 `claim`、物理动作是 `clone`；另有 `gc` 与 `image_import`。物理动作及其拥有的 `ResourceRequest` 参数由 `resourceActionFields` 声明（`TenantID`/`Key` 由 operation scope 决定，不在此列）；未声明的动作，或携带该动作不拥有的参数，都在接纳事务内拒绝。

`resourceCommandPairs` 同一处声明每一个可产生的 `(物理动作, 公开动作)` 配对：`claim`/`claim` 与 `clone`/`claim` 校验同名参数与公开命令相等；`clone`/`fork_branch` 的分支快照来自本分支的捕获，与 fork 命令无关，所以该配对显式不比较。未声明的配对在接纳时拒绝，不冻结两份互相矛盾的文档。

公开命令词表由 `commandActions` 声明，同一份声明给出每种动作的交付义务。`SubmittableActions` 供 `sandbox` 的接纳分发表逐项核对，防止两侧词表分化。

`Intent` 与 `types.Command` 的字段拷贝是**手写白名单**，不是嵌入：凭据真值和不属于公开契约的新字段不得随契约变化自动进入冻结文档。`command_test.go` 按 JSON 键集合与字段类型核对两侧，并核对 `NewIntent` → `AcceptedCommand` 的全字段往返；新增公开字段必须先更新白名单，否则测试失败。

`ValidateDelivery` 读取 `commandActions` 声明的交付义务：claim 和生命周期命令交付对应 sandbox，fork 交付与冻结 ID 顺序一致的所有分支，checkpoint 创建与 golden build 交付已发布 checkpoint，refill 与 checkpoint 删除不交付对象。未登记动作是手工恢复状态，而不是“无义务交付”。提交投影、读取原 publication 和启动核验共用此检查。失败操作保留已获得的部分结果。

工作流核验业务结果后，在业务写入所在的 SQLite 事务中调用 `Finalizer.Apply`。`Succeed(id)` 沿用已累积的结果，`SucceedWithResult(id, result)` 在成功时写入指定结果，`Fail(id, result)` 在失败时保存部分结果与诊断。`renew` 和 paused `configure` 在接纳事务中完成，读者第一次见到的就是终态。需要后台工作的操作先提交接纳，再在完成事务中调用同一入口。创建时间取自接纳，完成时间取自终态写入。

一次 `Apply` 涉及多个 operation 时，先写入整批终态，再按传入顺序冻结视图。带调用者角色或 activate step 的 operation 通过 `internal/publication` 提供的 `ReadPublicationView` 读取当前事务中的业务视图并冻结 publication。fork 父结果使用子工作流已提交的 publication。事务所有者在全部步骤成功后提交，任一步失败则回滚整个事务。启动恢复发现历史 publication 缺失或损坏时会拒绝启动。

Step 只承载 recovery 枚举所需的原始字节和通用头；业务 owner 解码自己的 payload。测试的私有意图植入放在 testfixture，不恢复通用业务写 API。迁移与源码核对见 [能力清单](../../plans/evidence/027-capability-map.md)。
