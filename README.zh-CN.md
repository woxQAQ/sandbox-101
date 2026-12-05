# Haven / Loom

中文 · [English](README.md)

单宿主 microVM 引擎与 Sandbox 服务。整体职责见[资源架构](docs/architecture.md)和 [Sandbox 架构](docs/sandbox-architecture.md)，部署与组件契约从[文档索引](docs/README.md)进入。

Haven 在唯一 SQLite store 中负责租户与资源工作流，包括模板、warm pool、租约、休眠、checkpoint、fork、镜像、VM generation、清理和费用。Loom 接收明确对象，执行 Cloud Hypervisor、Linux 与文件系统效果，没有控制数据库。`havenctl` 使用业务 HTTP；`havenctl admin` 使用同一 daemon 的私有管理 socket。Rust guest 将 System、Admin 和非特权 Workload RPC 分开；Rust PID 1 挂载 EROFS/ext4/OverlayFS 根文件系统后启动 systemd。

## Workspace

仓库采用单一根目录 Go module（`github.com/woxQAQ/haven`），辅以独立的 `tools/` 开发工具模块和 Rust Cargo guest workspace。仓库根级只保留对外公开契约与可执行入口，所有 Haven 控制面与 Loom 宿主执行包统一收拢在 `internal/` 下。Haven 的 `internal/application.App` 在共享 `internal/workflow.Runtime` 与统一声明式 step registry（`StoreValidation` + `Reconciler`）之上按无环分层组装 `auth`、`tenant`、`image`、`machine`、`sandbox`（`sandbox.System`）、`supply`、`dataplane` 与 `gc` 能力。

| 目录 | 职责 |
|---|---|
| `cmd/{haven,havenctl}` | daemon 入口（含配置、flag 与 `slog` 初始化）与业务/管理 CLI（含严格 JSON 文件读写） |
| `internal/{api,application,auth,tenant,workflow,store,machine,sandbox,supply,image,gc,dataplane,egress,config,errs,fsutil,unixsock}` | Haven 持久控制面、HTTP/UDS adapters、SQLite 与凭据存储、无环领域工作流、统一 step registry 与恢复调度 |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | 明确宿主效果：强类型 Cloud Hypervisor 客户端与 cgroup v2 launcher（`ch`）、原生 netlink/nftables 网络与策略（`net`）、OCI/EROFS 物化（`erofs`）、统一 Admin/System/Workload vsock 客户端（`guest`）及 inode 锚定存储（`storage`） |
| `guest/` | Rust guest 二进制（`agent/`、`init/`、`systemd/`） |
| `image/` | Guest VM 镜像构建文件（`Dockerfile`）与内核配置基线（`kernel.config`） |
| `protocol/` | 长度前缀 JSON+二进制 guest wire 帧编解码（`package protocol`） |
| `sdk/` | 业务与管理客户端、guest RPC |
| `types/` | 共享 wire 数据，以及经过清理的错误 payload |
| `tools/` | 固定版本的 `calltree`、`longcond`、`sqlfmt`、`structfmt`、`sqlc` 等开发工具 |

daemon 配置与 `slog` 初始化位于 `cmd/haven/{config,logging}.go`，CLI 配置、参数解析与严格 JSON I/O 位于 `cmd/havenctl/`，`internal/config` 提供共享文件/env/flag 解码。

## 构建与本地验证

需要 Linux、匹配 `go.mod` 声明的 Go、Rust/Cargo 和 `just`。脚本还需要 Bash、Python >=3.11、GNU coreutils 与 ripgrep；二进制检查需要 file 和 binutils，lint 与格式化需要 golangci-lint。预先准备 PATH，或使用[可选 Nix shell](nix/README.md)。普通构建不初始化、不修改 `references/` 子模块。

```nu
just build
just test check test-race
just lint
just integration
just smoke
```

二进制输出为 `bin/{haven,havenctl}`。test、vet、lint 与 race 覆盖根 Go 模块、`tools/` 与 Rust guest workspace。`just test-race` 保留每包 10 分钟超时。`just integration` 构建真实 Rust Unix fixture，验证 Haven/SQLite、HTTP 与 guest RPC。`just smoke` 在自建私有状态中启动一个真实 daemon，检查业务与本机管理命令、writer 排他、配置、重启、GC 和离线备份。这两个入口均不启动 VM。

Haven 在发布前使用版本 0 的单份 baseline SQL，供运行时初始化和根 `sqlc.yaml` 使用。修改领域 SQL 后运行 `just generate-sql`、`just check-sql`；生成绑定纳入版本控制，普通构建不需要 sqlc。检查在私有临时目录生成，能识别缺失、修改和多余文件，不改写工作树。版本与事务边界见 [store migrations](internal/store/README.md)。

普通测试缺少工具或 ownership 权限时可能跳过 native 项。`just test-native` 强制 EROFS 覆盖，保留 race、count=1、300s 设置，stdout 仅输出 Go test JSON。native gate 还要求 shared/merged 物化与 GC 的实际 pass 事件：

```nu
python3 -I scripts/check-native-gate.py --negative
python3 -I scripts/check-native-gate.py
```

需要版本相同的 mkfs/fsck.erofs >=1.9.4 且 <2、dump.erofs、umoci 0.6.0 与 C 编译器。镜像工具直接执行；完整 merged/元数据验证需要 effective UID 0 和原生 ownership/xattr 支持。gate 不安装工具、不自动提权；negative 通过私有 PATH 隐藏 mkfs.erofs。日志和原始退出码保存在新建的 `build/native-gate/run.*`。详见[镜像验证](docs/image-materialization.md#validation)。

## HTTP 与配置

Haven 提供业务 HTTP 和私有管理 UDS。`--config FILE` 显式选择 YAML/JSON/TOML 文件，key 为平面的连字符名称。优先级为：显式 flag → 对应前缀环境变量 → 文件 → 默认值。前缀为 `HAVEN_`、`HAVENCTL_`、`HAVENCTL_ADMIN_`，对应的 `_CONFIG` 也可选择文件。未知/null key、非法数字边界、不完整 TLS 和已删除 flag 均拒绝。

```nu
haven --config /private/haven.yaml
with-env {HAVEN_LISTEN: "127.0.0.1:8888", HAVEN_LOG_FORMAT: "json"} {
    haven --config /private/haven.yaml
}
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

业务 intent（`tenant`、`claim`、`template`、`change ID`）和通用管理 `request` 必须使用 `--request-file FILE`。文件只接受一个 JSON 值，上限 1 MiB，拒绝未知字段；CLI 不读取 stdin。简单管理操作使用命名 flag。token 和包含 secret 的请求文件应放在私有目录中。daemon 日志写 stderr；`--log-level` 接受 debug/info/warn/error，`--log-format` 接受 text/json。

只有首次启动新的空私有 state 目录时使用 `--init`。完整启动、HTTP、管理与恢复契约见 [Haven control](docs/haven-control.md)。部署示例：[daemon](deploy/host/haven.example.yaml)、[service](deploy/host/haven.service)、[havenctl](deploy/client/havenctl.example.yaml)、[havenctl admin](deploy/client/havenctl-admin.example.yaml)。

## 静态 Guest 与镜像

```nu
just GUEST_TARGET=x86_64-unknown-linux-musl guest
# 也可以直接封装已准备的静态二进制。
just GUEST_ARTIFACT_DIR=/absolute/path/to/static-binaries guest
```

guest 构建需要 Rust musl target、readelf 与 GNU cpio。封装拒绝动态可执行文件，输出 `build/guest/{sandbox-agent,sandbox-init,initramfs}`，详见 [Guest 契约](guest/README.md)。提供 kernel 及满足[内置驱动要求](image/kernel.config)的 `build/kernel.config` 后，`just image` 构建 systemd guest 镜像。导出 OCI layout，再经 `havenctl admin import --key KEY --oci-layout PATH --digest DIGEST` 导入。

默认 `layered-erofs-v1` 共享不可变 layer payload；显式 `merged-oci-erofs-v1` 走隔离的 umoci 物化。已发布 digest/materialization 身份固定，非法数据不自动回退到另一 profile。

## 验证入口

描述早期记录中的 `product` 时，可按调用方写成「Sandbox API」，按行为写成「申请 sandbox」「从 checkpoint 分支」或「恢复租约中的实例」。描述 `acceptance` 时写明哪项检查在什么源码、材料与宿主上通过。目标宿主的设备权限、网络和资源预算另见[部署说明](deploy/host/README.md)。

native、跨 UID 或 VM 验证前，先阅读[测试输入与 runner 边界](scripts/README.md)。guest 镜像测试需要固定版本的静态 VMM、配套 kernel、完整 systemd guest userspace、封装后的 guest、可用 `/dev/kvm` 与 namespace/mapping。artifact 存储必须让 stat 和 `/proc/PID/maps` 报告相同 device identity。

```nu
bash scripts/prepare-vm-materials.sh /absolute/path/to/materials
just VM_MATERIALS_DIR=/absolute/path/to/materials GUEST_ROOTFS_DIR=/absolute/path/to/rootfs GUEST_IMAGE_ARTIFACTS_DIR=/dev/shm/haven-guest-image guest-image-e2e
just host-policy-e2e
with-env {SANDBOX_RUNTIME_IO_MAX: $env.HAVEN_IO_MAX} {
    just VM_MATERIALS_DIR=/absolute/path/to/materials RUNTIME_OCI_LAYOUT=/absolute/path/to/oci RUNTIME_ARTIFACTS_DIR=/private/new-runtime runtime-e2e
}
```

| 入口 | 实际运行的场景 |
|---|---|
| `guest-image-e2e` | 用 Cloud Hypervisor 启动两种 OCI 布局，检查 guest 看到的文件、元数据和快照恢复后的写时复制。KVM 是 VMM 使用的 Linux 虚拟化接口。 |
| `host-policy-e2e` | 在宿主 namespace 内发送 TCP 流量、给 cgroup 内的进程施加负载，观察网络策略与资源限额是否生效。需要 TUN、网络工具和委派了 controller 的 user systemd manager。 |
| `runtime-e2e` | 启动私有 Haven，验证 VM 供给、daemon 重启后接管存活 VM，以及 guest 经 TAP 的 TCP 通信。另需 bindfs、`/dev/fuse`、subordinate UID/GID mapping 和显式块设备 I/O 预算。 |
| `privileged-e2e` | 通过 `SANDBOX_E2E_*` 连接已配置的私有 Haven 部署，运行 sandbox 生命周期场景。 |

缺少必需输入会使对应测试失败。已运行的命令、源码和材料见[历史验证记录](docs/verification-history.md)。

## 持久与当前边界

已接纳 operation 的请求、幂等身份与终态固定；取消等待不会取消工作。未知效果保留资源与费用，直到可信核验确认退休。capture 使用独立磁盘，clone 引用的不可变 RAM backing 会继续保留。

离线元数据备份包含 SQLite 快照、可重新交付的凭据文件及各文件校验和。磁盘与 RAM 单独备份。restore 必须显式 review，review 不授予重放、数据面或 GC 权限。GC 通过持久 inode 删除意图与原子责任交接退休已经证明可回收的资源。

none/proxy 网络保持 NIC off；direct 在开启前核验绑定实例的 IPv4 CIDR/flow 策略。hostname 过滤和凭据注入需 proxy，出网凭据真值保存在节点私有凭据目录并按不可变版本 ID 引用。Preview 使用签名 path，没有每 sandbox 独立浏览器 origin。递归文件 watch、跨节点恢复、远端快照归档与 gossip placement 尚未实现。详细边界见[控制契约](docs/haven-control.md)与 [Sandbox 契约](docs/sandbox-api.md)。
