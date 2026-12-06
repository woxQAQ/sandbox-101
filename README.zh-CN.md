<!-- prettier-ignore -->
<div align="center">

# Haven / Loom

*基于 Cloud Hypervisor、SQLite、EROFS 与静态 Rust Guest 的单宿主 microVM 引擎与 Sandbox 服务*

[![CI](https://img.shields.io/github/actions/workflow/status/woxQAQ/sandbox-101/check.yml?style=flat-square&label=CI)](https://github.com/woxQAQ/sandbox-101/actions/workflows/check.yml)
![Go 1.26.5](https://img.shields.io/badge/Go-1.26.5-00ADD8?style=flat-square&logo=go&logoColor=white)
![Rust Guest](https://img.shields.io/badge/Rust-Guest%20Workspace-DEA584?style=flat-square&logo=rust&logoColor=white)
![Linux KVM](https://img.shields.io/badge/Linux-KVM%20%2F%20Cloud%20Hypervisor-FCC624?style=flat-square&logo=linux&logoColor=black)

中文 · [English](README.md)

[核心特性](#核心特性) • [架构与目录](#架构与目录) • [构建与本地验证](#构建与本地验证) • [使用与配置](#使用与配置) • [静态 Guest 与镜像](#静态-guest-与镜像) • [运行时验证入口](#运行时验证入口) • [文档导航](#文档导航)

</div>

**Haven** 是单宿主控制面，在唯一 SQLite 数据库中以资源状态机和后台 Reconciler 管理租户 Sandbox、golden 构建、warm pool、租约、休眠、checkpoint、fork、OCI/EROFS 镜像、配额聚合与垃圾回收。**Loom** 是同进程宿主效果库，负责驱动 Cloud Hypervisor、cgroup v2、Linux netlink/nftables、EROFS 镜像物化与 AF_VSOCK，不维护控制数据库。

> [!NOTE]
> `havenctl` 访问 Haven 的同步业务 HTTP API；`havenctl admin` 访问同一 daemon 基于 `SO_PEERCRED` 鉴权的私有管理 Unix Socket。全部架构与组件契约见 [docs/README.md](docs/README.md)。

## 核心特性

- **资源中心 SQLite 控制面** — 所有变更 HTTP 端点直接同步返回，支持可选 `Idempotency-Key` 重试去重、租户配额与宿主容量实时聚合，以及崩溃安全的启动与后台对账。
- **完整 Sandbox 生命周期** — 支持冷启动、golden 快照克隆、warm pool 预热认领、pause/resume（含数据面透明唤醒）、checkpoint、回滚与 1–32 分支 fork，保持独立可写盘与 COW 不可变 RAM backing。
- **Fail-closed 宿主隔离** — 非特权 Cloud Hypervisor 进程按 PID + `start_time` + cgroup v2 与 `/proc/PID/maps` 私有 COW 映射核验；单个损坏对象隔离为 `quarantined`，绝不阻断 daemon 启动或其他租户。
- **分层与合并 OCI/EROFS 镜像** — 默认 `layered-erofs-v1` 在镜像间共享按 `diff_id` 寻址的不可变 EROFS 层载荷；显式 `merged-oci-erofs-v1` 通过隔离 `umoci` 构建自包含根镜像，绝不静默回退。
- **双门户静态 Rust Guest** — 极简 musl `sandbox-init` 挂载 EROFS/ext4/OverlayFS 后移交 `systemd`；`sandbox-agent` 将宿主 Control（`vsock:2046`）与非特权租户 Workload（`vsock:2048`）隔离在长度前缀 JSON+二进制帧协议之上。
- **严格出网与凭据边界** — `none`/`proxy` 模式保持 NIC off；`direct` 模式在开启 NIC 前核验绑定实例的 IPv4 CIDR/flow nftables 策略；第三方 secret 真值仅存节点私有 `credentials/secrets/`（不入 SQLite、备份或 guest），由宿主 HTTPS 代理注入。

## 架构与目录

```mermaid
flowchart LR
    C[havenctl / SDK] --> B[业务 HTTP]
    M[havenctl admin] --> U[私有管理 UDS]
    B --> H[Haven 控制面 & Reconciler]
    U --> H
    H --> D[(SQLite + 私有凭据目录)]
    H --> L[internal/loom 显式宿主效果]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H -->|Workload 2048| G[Rust sandbox-agent]
    L -->|Control 2046| G
```

仓库采用单一根目录 Go module（`github.com/woxQAQ/haven`）、独立的 `tools/go.mod` 开发工具清单，以及用于 guest 二进制的 Rust Cargo workspace。根级只保留对外公开契约与可执行入口，全部控制面与宿主运行时包收拢在 `internal/` 下。

| 目录 | 职责 |
| --- | --- |
| `cmd/{haven,havenctl}` | daemon 入口（配置、flag、`slog`、`doctor`、离线备份/恢复）与业务/管理 CLI |
| `internal/{api,application,auth,tenant,store,sandbox,image,gc,dataplane,egress,config,errs,fsutil,syncutil,unixsock}` | Haven 控制面：HTTP/UDS 适配、SQLite 与凭据存储、生命周期与 `Reconciler`、GC、egress 代理 |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | 明确宿主效果：强类型 Cloud Hypervisor 客户端与 cgroup v2 launcher（`ch`）、原生 netlink/nftables 网络与策略（`net`）、OCI/EROFS 物化（`erofs`）、vsock 客户端（`guest`）及产物存储（`storage`） |
| `guest/` | Rust guest workspace：`agent/`（`sandbox-agent`）、`init/`（`sandbox-init`）与 `systemd/` unit |
| `image/` | Guest 启动载体（`boot/`）、systemd OCI 镜像构建文件（`Dockerfile`）与内核配置基线（`kernel.config`） |
| `protocol/` | 长度前缀 JSON+二进制 guest wire 帧编解码（`package protocol`） |
| `sdk/` | Go 业务 HTTP、管理 UDS 与 guest RPC 客户端 |
| `types/` | 共享 wire 数据结构与经过清理的 API 错误载荷 |
| `tools/` | 独立的 `tools/go.mod`，固定 `github.com/woxQAQ/go-tools`（`loong`、`structfmt`）与 `sqlc` |
| `deploy/host/` 与 `nix/` | 标准 Linux 宿主部署模板/unit 及可选 Nix flake、devShell 与 NixOS 模块 |

## 构建与本地验证

### 前置依赖

- Linux、匹配 `go.mod` 的 **Go**（`1.26.5`）、**Rust/Cargo** 与 **`just`**
- 脚本需要 **Bash**、**Python >= 3.11**、GNU coreutils 与 **`ripgrep`**
- lint/格式化需要 **`golangci-lint`**；静态 guest 封装需要 **`readelf`** 与 GNU **`cpio`**

> [!TIP]
> 若本机安装了 Nix，直接进入 `nix develop` 即可获得完整的开发与原生 EROFS 工具链。详见 [nix/README.md](nix/README.md)。

### 常用检查

```bash
just build                 # 构建 bin/{haven,havenctl} 与 Rust guest workspace
just test check test-race  # Go 单测与组件测试、Rust 测试、go vet、rustfmt、clippy 与 race 检测
just lint                  # 对根 Go 模块运行 golangci-lint
just integration           # 跨进程 Go relay <-> Rust unix_fixture 及黑盒 daemon/CLI 集成测试
```

`just test`、`just check`、`just lint` 与 `just test-race` 覆盖根 Go 模块（含 `internal/` 下的包级单测与 `test/component/` 下依托 `test/fake`、`test/oci`、`test/harness` 的进程内控制面组件测试）和 Rust guest workspace，均不启动 VM。

### 代码规范与 SQL 代码生成

```bash
just check-loong           # 运行固定的 github.com/woxQAQ/go-tools loong（检查超长条件与过多参数）
just fmt                   # 运行 structfmt、golangci-lint fmt 与 cargo fmt
just generate-sql          # 基于 internal/store/migrations 与 sqlc.yaml 重新生成 sqlc 绑定
just check-sql             # 在不修改工作区的前提下校验已提交的 dbgen 绑定与 sqlc.yaml 一致
```

生成的 `sqlc` 绑定已纳入版本控制，普通构建无需安装 `sqlc`。

### 原生 EROFS 验证

```bash
just test-native           # SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./...
```

> [!NOTE]
> 快速 `just test` 缺少原生工具或权限时会跳过 native 用例。`just test-native` 在缺少匹配版本 `mkfs.erofs`/`fsck.erofs`（`>=1.9.4` 且 `<2`）、`dump.erofs`、`umoci 0.6.0` 或 C 编译器时直接失败；完整 merged 布局的 ownership/xattr 验证需要 effective UID 0。详见 [docs/image-materialization.md#validation](docs/image-materialization.md#validation)。

## 使用与配置

### 配置优先级与启动

通过 `--config FILE` 显式指定 YAML/JSON/TOML 配置文件，key 为平面连字符名称。优先级从高到低为：

1. 显式命令行 flag
2. 对应前缀环境变量（`HAVEN_`、`HAVENCTL_`、`HAVENCTL_ADMIN_`；`*_CONFIG` 可指定配置文件）
3. 配置文件
4. 默认值

未知/null key、非法数值边界、不完整 TLS 对和未知 flag 均会拒绝启动。daemon 日志输出至 `stderr`（`--log-level debug|info|warn|error`，`--log-format text|json`）。

```bash
# 执行全项宿主预检（KVM、TUN、cgroup v2、nftables、镜像工具、COW 存储、状态目录）
haven --config /etc/haven/config.yaml --mode doctor

# 首次初始化新的空 0700 私有状态目录
haven --config /private/haven.yaml --init

# 常规启动（可叠加环境变量覆盖）
HAVEN_LISTEN="127.0.0.1:8888" HAVEN_LOG_FORMAT="json" haven --config /private/haven.yaml
```

> [!IMPORTANT]
> 仅在首次启动新的空私有状态目录时使用 `--init`，切勿对已有状态目录重复传入 `--init`。

### 业务与管理 CLI

```bash
# 携带幂等键与严格 JSON 请求文件领取 sandbox
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim

# 通过私有管理 UDS 查看状态、导入 OCI 镜像或执行 GC 演练
havenctl admin status --config /private/havenctl-admin.yaml
havenctl admin import --config /private/havenctl-admin.yaml --oci-layout /private/oci --digest 'sha256:<manifest-hex>'
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

> [!NOTE]
> 变更命令（`tenant`、`credentials`、`claim`、`build`、`configure`、`rollback`）与通用管理 `request` 需提供 `--request-file FILE`，`renew`、`fork`、`fork-checkpoint` 可选提供。请求文件仅接受单个 JSON 值（`<= 1 MiB`）、拒绝未知字段，且 CLI 永不读取 `stdin`。完整参数见 `havenctl --help` / `havenctl admin --help`。

## 静态 Guest 与镜像

```bash
# 构建可复现的 guest-boot 载体镜像（固定版本 Linux 内核 + 静态 musl sandbox-init/agent）
just boot-image

# 基于 guest-boot 构建 systemd guest OCI 镜像
just image

# 或单独构建/封装静态 guest 二进制到 build/guest/（供 VM E2E 套件使用）
just guest
just package-guest /absolute/path/to/static-binaries
```

`image/boot/Dockerfile` 按固定版本与校验和（`image/boot/kernel-version`、`image/boot/kernel-sha256`、`image/kernel.config`）构建 guest 内核、静态 musl `sandbox-init`（`initramfs`）和 `sandbox-agent` 为 `scratch` 载体镜像（`guest-boot`），`image/Dockerfile` 通过 `COPY --from=boot` 消费。导出 OCI layout 后经 `havenctl admin import --oci-layout PATH --digest DIGEST` 导入。

- **`layered-erofs-v1`（默认）** — 共享不可变层 EROFS 载荷并按镜像生成轻量元数据镜像。
- **`merged-oci-erofs-v1`（显式）** — 经隔离 `umoci` 物化为单文件根镜像。已发布的 digest/layout 身份固定，绝不跨 profile 自动回退。

## 运行时验证入口

执行内核边界或真实 VM 验证前，请先阅读 [scripts/README.md](scripts/README.md)。

| 命令 | 层次 | 验证内容 |
| --- | --- | --- |
| `just kernel-capture-isolation` | L2 内核边界 | 独立 user/mount/PID namespace 内验证跨 UID 快照捕获隔离 |
| `just kernel-host-policy` | L2 内核边界 | 委派 user systemd cgroup 与独立 netns 内验证 netlink/nftables SNAT、流限与资源硬限 |
| `just e2e-guest-image <materials> <rootfs>` | L4 真实 KVM E2E | Cloud Hypervisor 启动两种 OCI 布局：文件元数据、xattr/ACL/cap、guest RPC 与快照 COW 恢复 |
| `just e2e-runtime <materials> <oci> [dir]` | L4 真实 KVM E2E | 私有 Haven daemon：SIGKILL 存活接管、完整生命周期、warm pool 复用、direct TAP TCP 与 HTTPS proxy 凭据注入 |
| `just e2e-external` | L4 真实 KVM E2E | 通过 `SANDBOX_E2E_*` 针对调用方预部署的私有 Haven 运行完整生命周期套件 |

```bash
# L2 · 内核/权限边界测试（不启动 Haven daemon，不启动 VM）
just kernel-capture-isolation
just kernel-host-policy

# L4 · 真实 KVM / Cloud Hypervisor E2E 套件
just e2e-guest-image /absolute/path/to/materials /absolute/path/to/rootfs
SANDBOX_RUNTIME_IO_MAX="$HAVEN_IO_MAX" \
  just e2e-runtime /absolute/path/to/materials /absolute/path/to/oci /private/new-runtime
```

> [!IMPORTANT]
> VM 套件需要可用 `/dev/kvm`、固定版本的静态 Cloud Hypervisor 二进制与构建收据、配套内核、完整 guest systemd rootfs、封装后的 guest 二进制，以及 `stat(2)` 与 `/proc/PID/maps` 报告一致 device/inode 身份的存储。缺少必需输入会直接失败，而非跳过。

## 持久与安全边界

- **重启接管与单对象隔离** — daemon 重启时，`Reconciler` 按 PID + `start_time` + cgroup 探活并接管存活 VM；探活不确定（`ErrUnknown`）保留现场，单个损坏对象标记 `quarantined` 隔离，不阻断启动或其他租户。
- **快照、离线备份与 GC** — capture 产出独立可写盘，clone 引用的不可变 RAM backing 在最后引用释放前保留。停服执行 `haven --mode backup` 持有独占 writer lock，经 `VACUUM INTO` 导出 `haven.db` 并写入 SHA-256 摘要清单（排除第三方 secret；磁盘与 RAM 单独备份）。GC 在核验无活跃进程/引用、路径严格位于受控根目录且无 symlink 逃逸后幂等回收 `deleting` 与无引用产物。
- **网络与凭据隔离** — `none`/`proxy` 保持 NIC off；`direct` 开启前核验绑定实例的 IPv4 CIDR/flow 策略。hostname 过滤与凭据注入需 `proxy`；secret 真值仅存节点私有 `credentials/secrets/` 并按不可变版本 ID 引用。
- **当前范围边界** — Preview 使用签名路径，不提供每 sandbox 独立浏览器 origin。文件 watch、跨节点恢复、远端快照归档与 gossip placement 不在当前单宿主实现范围内。

## 文档导航

完整契约与运维指南从[文档索引](docs/README.md)进入：

| 主题 | 文档 |
| --- | --- |
| 资源与控制面架构 | [docs/architecture.md](docs/architecture.md) |
| Sandbox 生命周期、池、配额与数据面 | [docs/sandbox-architecture.md](docs/sandbox-architecture.md) |
| 持久化、快照、Reconciler、GC 与备份 | [docs/engine-integration.md](docs/engine-integration.md) |
| 业务 HTTP API、鉴权、SDK 与 Preview | [docs/sandbox-api.md](docs/sandbox-api.md) |
| Daemon 启动、配置、管理 UDS 与 `doctor` | [docs/haven-control.md](docs/haven-control.md) |
| OCI/EROFS 镜像物化与原生验证 | [docs/image-materialization.md](docs/image-materialization.md) |
| Direct IPv4 CIDR/flow 网络策略契约 | [docs/network-policy.md](docs/network-policy.md) |
| 宿主 egress 代理与凭据注入 | [internal/egress/README.md](internal/egress/README.md) |
| Guest wire 协议与 Rust guest 契约 | [protocol/README.md](protocol/README.md) · [guest/README.md](guest/README.md) |
| 标准 Linux 宿主部署与 Nix 入口 | [deploy/host/README.md](deploy/host/README.md) · [nix/README.md](nix/README.md) |
| 测试 runner 边界与历史验证记录 | [scripts/README.md](scripts/README.md) · [docs/verification-history.md](docs/verification-history.md) |
