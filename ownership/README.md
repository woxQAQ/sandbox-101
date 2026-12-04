# 跨能力归属记录

sandbox、machine 和 supply 共享三种值。sandbox 核验当前业务归属，machine 核验 VM generation 与物理资源责任。

- `SandboxBirth` 保存逻辑 sandbox 创建时的镜像、规格、epoch、时间和供给来源。
- `SandboxRecord` 表示一条 sandbox 归属记录。sandbox 从当前 catalog 读取它，capture 和 lifecycle 等工作流也会冻结当时的记录。
- `StepInputRef` 用 operation ID 和输入摘要引用冻结的 step 输入。引用字段决定读取哪种 step，例如 VM 祖先读取 resource，capture 清理读取 capture，slot 赋值读取 warm claim。

冻结输入按 JSON 编码计算摘要，字段顺序、JSON 名称及指针的省略规则都是编码契约的一部分。`SandboxRecord.Birth` 在其中使用 `identity`。
