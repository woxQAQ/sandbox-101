# 文档索引

按任务阅读对应契约；构建入口在 [项目 README](../README.md)，agent 工作约束在 [AGENTS.md](../AGENTS.md)。

## 架构与跨模块契约

| 需要回答的问题 | 文档 |
|---|---|
| VM、存储、快照、网络与隔离由谁负责？ | [资源架构](architecture.md) |
| BootCache、模板构建、租约、分支、配额与数据接纳如何协同？ | [Sandbox 架构](sandbox-architecture.md) |
| 资源持久化、快照、Reconciler、GC 与备份如何工作？ | [资源集成契约](engine-integration.md) |
| OCI 支持哪些语义，如何生成和验证 EROFS？ | [镜像物化](image-materialization.md) |
| Direct CIDR/flow 策略如何安装、核验和撤销？ | [网络策略](network-policy.md) |

## 组件与运行

组件 README 保留在实现或部署材料旁，详细契约各有一个维护位置。

| 任务 | 文档 |
|---|---|
| Sandbox HTTP、令牌、SDK、配额与 Preview | [Sandbox API](sandbox-api.md) |
| Silo 启动、配置、管理 UDS 与备份 | [Silo control](silo-control.md) |
| Relay、CONNECT、SOCKS、凭据与代理资源限制 | [Egress](../internal/egress/README.md) |
| RPC 编码、方法与权限门户 | [Protocol](../protocol/README.md) |
| Guest 构建、根切换与 agent 契约 | [Guest](../guest/README.md) |
| Silo 宿主部署、资源预算、密钥与恢复 | [Host](../deploy/host/README.md) |
| 测试工具、输入材料与各 runner 范围 | [Scripts](../scripts/README.md) |
| 历史测试使用的源码、材料和运行结果 | [历史验证记录](verification-history.md) |

## RFC

- [RFC 0001 — 供给路径、暖池与快照语义](rfc/0001-provisioning-and-snapshot-semantics.md)
- [RFC 0002 — Clarify Domain Model](rfc/0002-clarify-domain-model.md)
- [RFC 0003 — E2B SDK 兼容层与原生 Python / JS (Node & Bun) SDK](rfc/0003-e2b-compat-and-polyglot-sdks.md)
- [RFC 0004 — 捕获与激活期 Guest Workload cgroup v2 Freezer](rfc/0004-guest-workload-cgroup-freezer.md)

## 参考实现研究

- [Microsandbox 深入剖析](research/microsandbox.md)：部署、网络、镜像/磁盘、快照和引导分析。
- [Cocoonstack 深入剖析](research/cocoonstack.md)：Cocoon、sandboxd、Kubernetes 与 macOS 分支的部署、网络、存储和恢复机制。
- [CubeSandbox 深入剖析](research/cubesandbox.md)：集群组件、CubeVS 与透明代理、业务磁盘、CubeCoW、S3 跨节点恢复和客体引导。
- [三个 sandbox 项目的架构比较](research/sandbox-comparison.md)：按部署责任、网络权限、磁盘共享、快照恢复与产品生命周期比较设计取舍。

## 维护边界

- `docs/` 解释当前架构与跨组件契约；源码、配置、协议 schema 和构建入口仍是字段、默认值与命令的事实来源。
- 架构只保留职责、关键协议、理由和不变量；具体 API/格式/状态矩阵维护在对应专项契约，通过链接引用。
- 组件 README 与部署材料就近维护操作说明；文档索引只负责导航，不复制正文。
