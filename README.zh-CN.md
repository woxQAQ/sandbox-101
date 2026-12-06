# Haven / Loom

中文 · [English](README.md)

单宿主 microVM 引擎与 Sandbox 服务。整体职责见[资源架构](docs/architecture.md)和 [Sandbox 架构](docs/sandbox-architecture.md)，部署与组件契约从[文档索引](docs/README.md)进入。

Haven 在唯一 SQLite 数据库中以资源状态机与后台 Reconciler 管理租户和资源生命周期，包括 golden 构建、warm pool、租约、休眠、checkpoint、fork、镜像、清理与实时配额聚合。Loom 接收明确对象，执行 Cloud Hypervisor、Linux 与文件系统效果，不维护控制数据库。`havenctl` 使用业务 HTTP；`havenctl admin` 使用同一 daemon 的私有管理 socket。Rust guest 将 System、Admin 和非特权 Workload RPC 分开；Rust PID 1 挂载 EROFS/ext4/OverlayFS 根文件系统后启动 systemd。

## Workspace

仓库采用单一根目录 Go module（`github.com/woxQAQ/haven`），辅以独立的 `tools/` 开发工具模块和 Rust Cargo guest workspace。仓库根级只保留对外公开契约与可执行入口，所有 Haven 控制面与 Loom 宿主执行包统一收拢在 `internal/` 下。`internal/application.App` 在 `internal/store` 之上直接装配 `auth`、`tenant`、`image`、`sandbox`、`dataplane`、`gc` 与启动/后台 `Reconciler`。

| 目录 | 职责 |
|---|---|
| `cmd/{haven,havenctl}` | daemon 入口（含配置、flag 与 `slog` 初始化）与业务/管理 CLI（含严格 JSON 文件读写） |
| `internal/{api,application,auth,tenant,store,sandbox,image,gc,dataplane,egress,config,errs,fsutil,syncutil,unixsock}` | Haven 控制面：HTTP/UDS adapters、SQLite 与凭据存储、资源生命周期与 Reconciler、GC、egress 代理 |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | 明确宿主效果：强类型 Cloud Hypervisor 客户端与 cgroup v2 launcher（`ch`）、原生 netlink/nftables 网络与策略（`net`）、OCI/EROFS 物化（`erofs`）、统一 Admin/System/Workload vsock 客户端（`guest`）及产物存储（`storage`） |
| `guest/` | Rust guest 二进制（`agent/`、`init/`、`systemd/`） |
| `image/` | Guest VM 镜像构建文件（`Dockerfile`）与内核配置基线（`kernel.config`） |
| `protocol/` | 长度前缀 JSON+二进制 guest wire 帧编解码（`package protocol`） |
| `sdk/` | 业务与管理客户端、guest RPC |
| `types/` | 共享 wire 数据，以及经过清理的错误 payload |
| `tools/` | 固定版本的 `calltree`、`longcond`、`sqlfmt`、`structfmt`、`long-funcparam-detectorgo`、`sqlc` 等开发工具 |

daemon 配置与 `slog` 初始化位于 `cmd/haven/{config,logging}.go`，CLI 配置、参数解析与严格 JSON I/O 位于 `cmd/havenctl/`，`internal/config` 提供共享文件/env/flag 解码。

## 构建与本地验证

需要 Linux、匹配 `go.mod` 声明的 Go、Rust/Cargo 和 `just`。脚本还需要 Bash、Python >=3.11、GNU coreutils 与 ripgrep；guest 封装需要 `readelf` 和 GNU `cpio`；lint 与格式化需要 `golangci-lint`。预先准备 PATH，或使用[可选 Nix shell](nix/README.md)。普通构建不初始化、不修改 `references/` 子模块。

```nu
just build
just test check test-race
just lint
just integration
```

二进制输出为 `bin/{haven,havenctl}`。`just test`、`just check`、`just lint` 与 `just test-race` 覆盖 `internal/` 下的包级单测、`test/component/` 下的进程内控制面皮下测试（依托 `test/fake`、`test/oci` 与 `test/harness`）、`tools/` 与 Rust guest workspace。`just integration` 构建 `bin/{haven,havenctl}` 与真实 Rust Unix fixture，运行 `test/integration/` 下的无特权跨进程集成测试（Go relay ↔ Rust agent RPC，以及黑盒 daemon/CLI 双协议、writer 排他、配置、重启、GC、`doctor` 和离线备份/还原闭环），均不启动 VM。

`just check-funcparams` 与 `just check-longconds` 运行 `tools/` 中的 AST 检查器，只扫描项目自有 Go 代码（自动排除生成的 `dbgen`、`references/` 与 `third_party/`）。

Haven 的单份 baseline schema（`internal/store/migrations/000000_baseline.up.sql`）同时供运行时初始化和根 `sqlc.yaml` 使用。修改 SQL 后运行 `just generate-sql` 和 `just check-sql`；生成绑定纳入版本控制，普通构建不需要 `sqlc`。

普通 `just test` 缺少工具或 ownership 权限时可能跳过 native 项。`just test-native` 设置 `SANDBOX_REQUIRE_EROFS_TESTS=1` 运行 `go test -race ./...`，缺工具直接失败。需要匹配版本的 `mkfs.erofs`/`fsck.erofs`（>=1.9.4 且 <2）、`dump.erofs`、`umoci` 0.6.0 与 C 编译器；完整 merged 布局的 ownership/xattr 验证需要 effective UID 0。详见[镜像验证](docs/image-materialization.md#validation)。

## HTTP 与配置

Haven 提供业务 HTTP 和私有管理 UDS。`--config FILE` 显式选择 YAML/JSON/TOML 文件，key 为平面的连字符名称。优先级为：显式 flag → 对应前缀环境变量 → 文件 → 默认值。前缀为 `HAVEN_`、`HAVENCTL_`、`HAVENCTL_ADMIN_`，对应的 `_CONFIG` 也可选择文件。未知/null key、非法数字边界、不完整 TLS 和未知 flag 均拒绝。

```nu
haven --config /private/haven.yaml
with-env {HAVEN_LISTEN: "127.0.0.1:8888", HAVEN_LOG_FORMAT: "json"} {
    haven --config /private/haven.yaml
}
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

变更命令（`tenant`、`credentials`、`claim`、`build`、`configure`、`renew`、`rollback`、`fork`、`fork-checkpoint`）和通用管理 `request` 必须使用 `--request-file FILE`（仅接受单个 JSON 值，上限 1 MiB，拒绝未知字段；CLI 不读 stdin）。`--key` 为可选的 `Idempotency-Key` 幂等键。daemon 日志写 stderr；`--log-level` 接受 `debug`/`info`/`warn`/`error`，`--log-format` 接受 `text`/`json`。

只有首次启动新的空私有 state 目录时使用 `--init`。完整启动、HTTP、管理与恢复契约见 [Haven control](docs/haven-control.md)。宿主部署示例见 [deploy/host/](deploy/host/README.md)（[daemon 配置](deploy/host/haven.example.yaml)、[systemd unit](deploy/host/haven.service)）；CLI 参数见 `havenctl --help` / `havenctl admin --help`。

## 静态 Guest 与镜像

```nu
# 构建可复现的 guest-boot 载体镜像（固定版本 Linux 内核 + 静态 musl sandbox-init/agent）：
just boot-image
# 基于 guest-boot 构建 systemd guest OCI 镜像：
just image

# 或单独构建/封装静态 guest 二进制到 build/guest/（供 VM E2E 测试使用）：
just guest
just package-guest /absolute/path/to/static-binaries
```

`image/boot/Dockerfile` 按固定版本与校验和（`image/boot/kernel-version`、`image/boot/kernel-sha256`、`image/kernel.config`）构建 guest 内核、静态 musl `sandbox-init`（`initramfs`）和 `sandbox-agent` 为 `scratch` 载体镜像（`guest-boot`），`image/Dockerfile` 通过 `COPY --from=boot` 消费。导出 OCI layout 后经 `havenctl admin import --oci-layout PATH --digest DIGEST` 导入。详见 [Guest 契约](guest/README.md) 与 [宿主部署指南](deploy/host/README.md)（含 `haven --config /etc/haven/config.yaml --mode doctor` 全项宿主预检）。

默认 `layered-erofs-v1` 共享不可变 layer payload；显式 `merged-oci-erofs-v1` 走隔离的 `umoci` 物化。已发布 digest/materialization 身份固定，非法数据不自动回退到另一 profile。

## 验证入口

native、跨 UID 或 VM 验证前，先阅读[测试输入与 runner 边界](scripts/README.md)。guest 镜像测试需要固定版本的静态 VMM、配套 kernel、完整 systemd guest userspace、封装后的 guest、可用 `/dev/kvm` 与 namespace/mapping。artifact 存储必须让 `stat` 和 `/proc/PID/maps` 报告相同 device identity。

```nu
# L2 · 内核/权限边界测试（不启动 Haven daemon，不启动 VM）
just kernel-capture-isolation
just kernel-guest-fs
just kernel-host-policy

# L4 · 真实 KVM / Cloud Hypervisor E2E 套件
just e2e-guest-image /absolute/path/to/materials /absolute/path/to/rootfs
with-env {SANDBOX_RUNTIME_IO_MAX: $env.HAVEN_IO_MAX} {
    just e2e-runtime /absolute/path/to/materials /absolute/path/to/oci /private/new-runtime
}
```

| 入口 | 层次 | 实际运行的场景 |
|---|---|---|
| `kernel-capture-isolation` | L2 内核边界 | 在独立 user/mount/PID namespace 内验证跨 UID 快照捕获隔离 |
| `kernel-guest-fs` | L2 内核边界 | 在独立 user/mount/PID namespace 内验证 guest agent 跨 UID 文件系统隔离 |
| `kernel-host-policy` | L2 内核边界 | 在委派的 user systemd cgroup 与独立 netns 内验证网络策略与资源硬限 |
| `e2e-guest-image` | L4 真实 KVM E2E | `test/e2e/guestimage/`：用 Cloud Hypervisor 启动两种 OCI 布局，检查 guest 文件视图、元数据和快照恢复 COW |
| `e2e-runtime` | L4 真实 KVM E2E | `test/e2e/runtime/`：启动私有 Haven，验证 SIGKILL 存活接管、完整生命周期、warm pool 复用、direct TAP TCP 与 HTTPS proxy 凭据注入 |
| `e2e-external` | L4 真实 KVM E2E | 通过 `SANDBOX_E2E_*` 连接调用方预先部署的私有 Haven，运行 `TestExternalMicroVMLifecycle` |

缺少必需输入会使对应测试失败。历史记录见[历史验证记录](docs/verification-history.md)。

## 持久与当前边界

变更 HTTP 端点直接同步执行并返回资源结果；可选 `Idempotency-Key` 绑定请求摘要进行重试去重。daemon 重启时，Reconciler 按 PID + `start_time` + cgroup 探活并接管存活实例；探活不确定（`ErrUnknown`）保留现场，单个损坏对象标记 `quarantined` 且不阻断 daemon 或其他租户。capture 使用独立磁盘，clone 引用的不可变 RAM backing 会继续保留。

离线元数据备份经独占 writer lock 生成 SQLite 快照（`haven.db`）和带 SHA-256 校验和的清单；磁盘与 RAM 单独备份。GC 对标记为 `deleting` 或无引用的产物在核验无活跃进程、路径位于受控根目录内且无 symlink 逃逸后幂等清理。

`none`/`proxy` 网络保持 NIC off；`direct` 在开启前核验绑定实例的 IPv4 CIDR/flow 策略。hostname 过滤和凭据注入需 `proxy`，出网凭据真值仅存节点私有 `credentials/secrets/` 目录（绝不入 SQLite、备份或 guest），按不可变版本 ID 引用。Preview 使用签名 path，没有每 sandbox 独立浏览器 origin。递归文件 watch、跨节点恢复、远端快照归档与 gossip placement 尚未实现。详细边界见[控制契约](docs/haven-control.md)与 [Sandbox 契约](docs/sandbox-api.md)。
