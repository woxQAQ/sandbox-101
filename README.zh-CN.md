<!-- prettier-ignore -->
<div align="center">

# Silo

*基于 Cloud Hypervisor、SQLite、EROFS 与静态 Rust Guest 的单宿主 microVM 引擎与 Sandbox 服务*

[![CI](https://img.shields.io/github/actions/workflow/status/woxQAQ/sandbox-101/check.yml?style=flat-square&label=CI)](https://github.com/woxQAQ/sandbox-101/actions/workflows/check.yml)
![Go 1.26.5](https://img.shields.io/badge/Go-1.26.5-00ADD8?style=flat-square&logo=go&logoColor=white)
![Rust Guest](https://img.shields.io/badge/Rust-Guest%20Workspace-DEA584?style=flat-square&logo=rust&logoColor=white)
![Linux KVM](https://img.shields.io/badge/Linux-KVM%20%2F%20Cloud%20Hypervisor-FCC624?style=flat-square&logo=linux&logoColor=black)

中文 · [English](README.md)

</div>

**Silo** 是单宿主控制面，在唯一 SQLite 数据库中以资源状态机和后台 Reconciler 管理租户 Sandbox、启动缓存、warm pool、租约、休眠、checkpoint、fork、OCI/EROFS 镜像、配额聚合与垃圾回收；其内部的同进程无状态宿主效果库（`internal/host/`）负责驱动 Cloud Hypervisor、cgroup v2、Linux netlink/nftables、EROFS 镜像物化与 `AF_VSOCK`。业务方通过同步 HTTP API 与 Go `sdk` 接入，`siloctl` 则专用于访问本机基于 `SO_PEERCRED` 鉴权的私有管理 Unix Socket。

## 核心特性

- **资源中心 SQLite 控制面** — 变更 HTTP 端点同步返回，支持可选 `Idempotency-Key` 重试去重、租户配额与宿主容量实时聚合，以及崩溃安全的启动与后台对账。
- **完整 Sandbox 生命周期** — 支持冷启动、BootCache 克隆、warm pool 预热认领、pause/resume（含数据面透明唤醒）、template、checkpoint 与 1–32 分支 fork，保持独立可写盘与不可变 COW RAM backing。
- **Fail-closed 宿主隔离** — 非特权 Cloud Hypervisor 进程按 PID、`start_time`、cgroup v2 与 `/proc/PID/maps` 私有 COW 映射核验；探活不确定（`ErrUnknown`）保留现场，单个损坏对象隔离为 `quarantined`，不阻断启动或其他租户。
- **分层与合并 OCI/EROFS 镜像** — 默认 `layered-erofs-v1` 在镜像间共享按 `diff_id` 寻址的不可变 EROFS 层载荷；显式 `merged-oci-erofs-v1` 通过隔离 `umoci` 构建自包含根镜像，绝不跨 profile 静默回退。
- **双门户静态 Rust Guest** — 极简 musl `sandbox-init` 挂载 EROFS/ext4/OverlayFS 后移交 `systemd`；`sandbox-agent` 将宿主 Control（`vsock:2046`）与非特权租户 Workload（`vsock:2048`）隔离在长度前缀 JSON+二进制帧协议之上。
- **严格出网与凭据边界** — `none`/`proxy` 模式保持 NIC off；`direct` 模式在开启 NIC 前核验绑定实例的 IPv4 CIDR/flow nftables 策略。hostname 过滤与凭据注入需 `proxy`；第三方 secret 真值仅存节点私有 `credentials/secrets/`（不入 SQLite、备份或 guest）。

## 架构与目录

```mermaid
flowchart LR
    C[HTTP 客户端 / Go SDK] --> B[业务 HTTP]
    M[siloctl] --> U[私有管理 UDS]
    B --> H[Silo 控制面 & Reconciler]
    U --> H
    H --> D[(SQLite + 私有凭据目录)]
    H --> L[internal/host 显式宿主效果]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H -->|Workload 2048| G[Rust sandbox-agent]
    L -->|Control 2046| G
```

仓库包含单一根目录 Go module（`github.com/woxQAQ/silo`）、独立的 `tools/go.mod` 开发工具清单，以及用于 guest 二进制的 Rust Cargo workspace。

| 路径 | 职责 |
| --- | --- |
| `cmd/{silo,siloctl}` | daemon 入口（`serve`、`doctor`、离线备份/恢复、PKI/密钥轮换）与本地管理 UDS CLI（`status`、`image`、`gc`、`quarantine`） |
| `internal/` | Silo 控制面：HTTP/UDS API、鉴权、租户、SQLite 存储、生命周期与 `Reconciler`、镜像、GC、数据面、egress 代理 |
| `internal/host/` | 显式宿主效果：Cloud Hypervisor 与 cgroup v2（`ch`）、netlink/nftables（`net`）、OCI/EROFS（`erofs`）、vsock（`guest`）、产物存储（`storage`） |
| `guest/` | Rust guest workspace：`sandbox-agent`、`sandbox-init` 与 `systemd` unit |
| `image/` | Guest 启动载体（`boot/`）、systemd OCI 镜像（`Dockerfile`）与内核配置基线（`kernel.config`） |
| `protocol/`、`sdk/`、`types/` | Guest wire 编解码、Go HTTP/UDS/RPC 客户端及共享 DTO/错误载荷 |
| `test/` | 进程内组件测试、跨进程集成测试与 KVM E2E 套件 |
| `tools/` | 独立的 `tools/go.mod`，固定 `funclen`、`loong`、`structfmt` 与 `sqlc` |
| `deploy/host/`、`nix/` | Linux 宿主部署 unit/模板与可选 Nix flake/devShell/NixOS 模块 |

## 构建与本地验证

需要 Linux、Go `1.26.5`（与 `go.mod` 一致）、Rust/Cargo、`just`、Bash、Python >= 3.11、GNU coreutils、`ripgrep` 与 `golangci-lint`（封装静态 guest 另需 `readelf` 与 GNU `cpio`）。使用 Nix 时，`nix develop` 可直接提供完整开发与原生 EROFS 工具链，详见 [nix/README.md](nix/README.md)。

```bash
# 构建与核心测试套件（不启动 VM）
just build                 # 构建 bin/{silo,siloctl} 与 Rust guest workspace
just test check test-race  # Go 单测/组件测试、Rust 测试、go vet、rustfmt、clippy、race 检测
just lint                  # 对根 Go 模块运行 golangci-lint
just integration           # 跨进程 Go relay <-> Rust unix_fixture 及黑盒 daemon/CLI 集成测试

# 格式化、静态检查与 SQL 代码生成（生成的 sqlc 绑定已提交）
just fmt                   # 运行 structfmt、golangci-lint fmt 与 cargo fmt
just check-loong           # 运行固定的 go-tools loong（检查超长条件与过多参数）
just check-funclen         # 运行固定的 go-tools funclen（检查超长函数与方法）
just generate-sql          # 基于 internal/migration 与 sqlc.yaml 重新生成 sqlc 绑定
just check-sql             # 校验已提交的 dbgen 绑定与 sqlc.yaml 一致

# 原生 EROFS / umoci 验证
just test-native           # SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./...
```

`just test` 缺少原生工具或权限时会跳过 native 用例；`just test-native` 在缺少匹配版本 `mkfs.erofs`/`fsck.erofs`（`>=1.9.4` 且 `<2`）、`dump.erofs`、`umoci 0.6.0` 或 C 编译器时直接失败（完整 merged 布局 ownership/xattr 验证另需 UID 0）。详见 [docs/image-materialization.md#validation](docs/image-materialization.md#validation)。

## 使用与配置

通过 `--config FILE` 指定的配置文件支持平面连字符 YAML/JSON/TOML key 并严格校验（优先级：命令行 flag > `SILO_`/`SILOCTL_` 环境变量 > 配置文件 > 默认值）。daemon 日志输出至 `stderr`（`--log-level`、`--log-format`）。完整配置与控制契约见 [docs/silo-control.md](docs/silo-control.md)。

```bash
# 宿主预检（KVM、TUN、cgroup v2、nftables、镜像工具、COW 存储、状态目录）
silo doctor --config /etc/silo/config.yaml

# 首次初始化新的空 0700 私有状态目录（仅执行一次）
silo serve --config /private/silo.yaml --init

# 常规启动（可叠加环境变量覆盖）
SILO_LISTEN="127.0.0.1:8888" SILO_LOG_FORMAT="json" silo serve --config /private/silo.yaml
```

> [!IMPORTANT]
> 切勿对已有状态目录重复传入 `--init`。

```bash
# 私有管理 Unix Socket（SO_PEERCRED）
siloctl status --config /private/siloctl.yaml
siloctl image import team/silo-guest:v1 ./guest.tar.gz --config /private/siloctl.yaml
siloctl image import --config /private/siloctl.yaml --oci-layout /private/oci --digest 'sha256:<manifest-hex>'
siloctl gc --config /private/siloctl.yaml --dry-run
siloctl quarantine list --config /private/siloctl.yaml
```

完整命令与参数见 `silo --help` / `siloctl --help`。业务面操作（`claim`、`templates`、`checkpoints`、`fork`、`exec` 等）通过 HTTP API 与 Go `sdk` 提供。

## 静态 Guest 与镜像

```bash
just boot-image                                    # 可复现 guest-boot 载体（固定内核 + 静态 musl init/agent）
just image                                         # 基于 guest-boot 构建 systemd guest OCI 镜像
just guest                                         # 独立构建静态 musl guest 二进制 -> build/guest/
just package-guest /absolute/path/to/binaries      # 封装预构建静态 guest 二进制 -> build/guest/
```

`image/boot/Dockerfile` 按固定版本与校验和（`image/boot/kernel-version`、`image/boot/kernel-sha256`、`image/kernel.config`）构建 guest 内核、静态 musl `sandbox-init`（`initramfs`）和 `sandbox-agent` 为 `scratch` 载体镜像（`guest-boot`），`image/Dockerfile` 通过 `COPY --from=boot` 消费。导出 OCI layout 或归档后经 `siloctl image import` 导入。详见 [guest/README.md](guest/README.md) 与 [docs/image-materialization.md](docs/image-materialization.md)。

## 运行时验证入口

执行内核边界或真实 VM 验证前，请先阅读 [scripts/README.md](scripts/README.md)。

| 命令 | 层次 | 验证内容 |
| --- | --- | --- |
| `just kernel-capture-isolation` | L2 内核边界 | 独立 user/mount/PID namespace 内验证跨 UID 快照捕获隔离 |
| `just kernel-host-policy` | L2 内核边界 | 委派 user systemd cgroup 与独立 netns 内验证 netlink/nftables SNAT、流限与资源硬限 |
| `just e2e-guest-image <materials> <rootfs>` | L4 真实 KVM E2E | Cloud Hypervisor 启动两种 OCI 布局：文件元数据、xattr/ACL/cap、guest RPC 与快照 COW 恢复 |
| `just e2e-runtime <materials> <oci> [dir]` | L4 真实 KVM E2E | 私有 Silo daemon：`SIGKILL` 存活接管、完整生命周期、warm pool 复用、direct TAP TCP 与 HTTPS proxy 凭据注入（支持 `SANDBOX_RUNTIME_IO_MAX`） |
| `just e2e-external` | L4 真实 KVM E2E | 通过 `SANDBOX_E2E_*` 针对调用方预部署的私有 Silo 运行完整生命周期套件 |

VM 套件需要 `/dev/kvm`、固定版本的静态 Cloud Hypervisor 二进制与构建收据、配套内核、完整 guest systemd rootfs、封装后的 guest 二进制，以及 `stat(2)` 与 `/proc/PID/maps` 报告一致 device/inode 身份的存储。缺少必需输入会直接失败而非跳过。

## 范围与边界

- **离线备份与 GC** — `silo backup` 持有独占 writer lock，经 `VACUUM INTO` 导出 `silo.db` 并写入 SHA-256 摘要清单（排除第三方 secret；磁盘与 RAM 单独备份）。GC 在核验无活跃进程/引用、路径位于受控根目录且无 symlink 逃逸后幂等回收 `deleting` 与无引用产物。
- **当前范围** — 仅面向单宿主部署。Preview 使用签名路径，不提供每 sandbox 独立浏览器 origin。文件 watch、跨节点恢复、远端快照归档与 gossip placement 不在当前实现范围内。

## 文档导航

完整契约与运维指南从 [docs/README.md](docs/README.md) 进入：

| 主题 | 文档 |
| --- | --- |
| 资源与控制面架构 | [docs/architecture.md](docs/architecture.md) |
| Sandbox 生命周期、池、配额与数据面 | [docs/sandbox-architecture.md](docs/sandbox-architecture.md) |
| 持久化、快照、Reconciler、GC 与备份 | [docs/engine-integration.md](docs/engine-integration.md) |
| 业务 HTTP API、鉴权、SDK 与 Preview | [docs/sandbox-api.md](docs/sandbox-api.md) |
| Daemon 启动、配置、管理 UDS 与 `doctor` | [docs/silo-control.md](docs/silo-control.md) |
| OCI/EROFS 镜像物化与原生验证 | [docs/image-materialization.md](docs/image-materialization.md) |
| Direct IPv4 CIDR/flow 网络策略契约 | [docs/network-policy.md](docs/network-policy.md) |
| 宿主 egress 代理与凭据注入 | [internal/egress/README.md](internal/egress/README.md) |
| Guest wire 协议与 Rust guest 契约 | [protocol/README.md](protocol/README.md) · [guest/README.md](guest/README.md) |
| Linux 宿主部署与 Nix 入口 | [deploy/host/README.md](deploy/host/README.md) · [nix/README.md](nix/README.md) |
| 测试 runner 边界与历史验证记录 | [scripts/README.md](scripts/README.md) · [docs/verification-history.md](docs/verification-history.md) |
