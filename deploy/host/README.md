# Haven 宿主部署（标准 Linux）

本目录提供标准 Linux KVM 宿主的单机部署契约与配置模板，不假设任何特定发行版。一个 `haven` 进程独占 SQLite 控制库，提供业务 HTTP 和私有管理 UDS；`havenctl` 访问业务 HTTP，`havenctl admin` 访问本机管理 UDS。

控制面与 API 契约见 [Haven 控制契约](../../docs/haven-control.md) 与 [Sandbox 契约](../../docs/sandbox-api.md)；如需通过 Nix 打包或在本机用 Nix 运行，见 [Nix 入口](../../nix/README.md)。

## 标准目录布局

```text
/usr/local/bin/{haven,havenctl}
/usr/local/libexec/haven/{cloud-hypervisor,cloud-hypervisor.json}
/etc/haven/{config.yaml,root-token,haven.env}    # 目录 0700，token 0600
/var/lib/haven/                                  # 0700，haven.db、资源产物与私有 secrets
/run/haven/management.sock                       # 0600，SO_PEERCRED 仅允许 daemon/root
/sys/fs/cgroup/haven/                            # 独立于 haven.service 的持久 cgroup v2 根
```

## 宿主前置条件

- **内核与设备**：Linux x86_64/arm64，具备 KVM API 12（`/dev/kvm`）、`/dev/net/tun`、pidfd、`CLONE_INTO_CGROUP`、mount/PID/IPC/UTS/network namespaces、`pivot_root`、seccomp、cgroup v2（`cpu memory io pids`）。
- **工具链（在 `PATH` 可见）**：`mkfs.ext4`、`mkfs.erofs` 与 `fsck.erofs`（匹配版本 `>=1.9.4` 且 `<2`）、`dump.erofs`；如需使用 `merged-oci-erofs-v1` 兼容物化，另需 `umoci 0.6.0`。
- **存储文件系统**：`/var/lib/haven` 所在文件系统必须支持本地文件/目录 fsync、sparse file、hardlink（禁止 NFS/CIFS/SMB），且 `stat(2)` 与 `/proc/PID/maps` 报告一致的 device/inode 身份（禁止把 COW 快照放在 device identity 不一致的 Btrfs subvolume 或 overlayfs 上，`haven --mode doctor` 会直接实测验证）。
- **固定 VMM 制品**：Cloud Hypervisor 精确 revision 由 [cloud-hypervisor-revision](cloud-hypervisor-revision) 固定，需静态链接并启用 `kvm,io_uring`（含内置 seccomp）且附带 [build-cloud-hypervisor.sh](build-cloud-hypervisor.sh) 生成的 `cloud-hypervisor.json` 收据。目标机消费预构建产物，不在生产机现场编译。

## 首次部署（5 步闭环）

### 1. 准备二进制与非特权 VMM 身份

安装 `haven`、`havenctl` 到 `/usr/local/bin/`，安装预构建的 `cloud-hypervisor` 和 `cloud-hypervisor.json` 到 `/usr/local/libexec/haven/`。

创建专用非 root VMM 账号，将**主组（primary GID）**设为 `kvm`（注意 Loom 启动 VMM 前会清空 supplementary groups，因此不能仅靠 `usermod -aG kvm` 附加组，或需另配窄 udev ACL 授权 `/dev/kvm`）：

```bash
useradd --system --no-create-home --gid kvm --shell /usr/sbin/nologin haven-vmm
id haven-vmm   # 将实际 uid / gid（kvm 组 GID）填入 /etc/haven/config.yaml
```

### 2. 配置宿主网络、sysctl 与持久 cgroup 根

```bash
install -m 0644 deploy/host/90-haven.conf /etc/sysctl.d/90-haven.conf
sysctl --system

# 审查后加载宿主防火墙表 inet sandbox_engine（勿在 VMM 存活时清空 active_ifaces/active_ips）
nft -f deploy/host/sandbox-engine.nft

install -m 0644 deploy/host/haven-cgroup.service /etc/systemd/system/haven-cgroup.service
install -m 0644 deploy/host/haven.service /etc/systemd/system/haven.service
systemctl daemon-reload
systemctl enable --now haven-cgroup.service
```

### 3. 准备配置、Root Token 与块设备 I/O 预算

```bash
install -d -m 0700 /etc/haven
openssl rand -base64 36 > /etc/haven/root-token
chmod 0600 /etc/haven/root-token

install -m 0600 deploy/host/haven.example.yaml /etc/haven/config.yaml
# 编辑 /etc/haven/config.yaml：
#   - vmm-uid / vmm-gid 填 haven-vmm 实际值
#   - io-max 填 /var/lib/haven 所在真实块设备 major:minor 及预算（如 "259:0 rbps=209715200 wbps=209715200"）
```

> 可通过 `findmnt -no MAJ:MIN -T /var/lib/haven` 查看底层设备号。若需额外环境变量（如自定义 `PATH`），写入 `/etc/haven/haven.env`（0600）。

### 4. 执行全项宿主预检（`haven --mode doctor`）

`doctor` 直接复用 Loom 运行时校验，一次性检查 `hypervisor`、`devices`（含以 `vmm-uid`/`vmm-gid` 实测打开 KVM/TUN）、`cgroup`、`network`、`image-tools`、`storage`（含真实 1-page `MAP_PRIVATE` COW 身份探测）与 `state`：

```bash
haven --config /etc/haven/config.yaml --mode doctor
```

所有检查项 `ok: true` 且退出码为 `0` 后再进入下一步。

### 5. 初始化并启动服务

仅首次在空目录执行一次 `--init`，初始化成功后启动 systemd 服务并导入基础 guest 镜像：

```bash
haven --config /etc/haven/config.yaml --init
# 确认日志显示 listening 后 Ctrl-C 正常退出，再交由 systemd 托管：
systemctl enable --now haven.service

# 核验业务与管理状态一致
havenctl admin status

# 导入已构建并导出为 OCI layout 的 guest 镜像
havenctl admin import --oci-layout /private/oci --digest 'sha256:REPLACE_WITH_MANIFEST_HEX'
```

构建基础 guest 镜像的方式见 [README](../../README.md#static-guest-and-image)（`just boot-image` → `just image`）。

## 升级、回滚与备份 SOP

### 控制面无感热升级（无 Schema 变更）

[haven.service](haven.service) 设置了 `KillMode=process` 和 `SendSIGKILL=no`，且 VMM 位于独立的 `/sys/fs/cgroup/haven`，重启 `haven` 不会杀掉存活 VM：

1. 将新版本 `haven` 原子替换到 `/usr/local/bin/haven`。
2. 跑一次预检：`haven --config /etc/haven/config.yaml --mode doctor`。
3. 重启控制面：`systemctl restart haven.service`。
4. 新进程启动后 `Reconciler` 按 PID + `start_time` + cgroup 接管全部存活 VM；用 `havenctl admin status` 与日志确认正常。
5. 若异常，切回旧二进制并 `systemctl restart haven.service` 回滚。

### Schema 变更与离线备份 / 恢复

涉及数据库 schema 变更或主机维护时：

```bash
havenctl --config /private/root.yaml drain   # 拒绝新租约
# 等待活跃租约排空后停服
systemctl stop haven.service
# 独占 writer lock 拍取一致 SQLite 快照与校验清单（不含磁盘/RAM/第三方 secret）
haven --state-dir /var/lib/haven --mode backup --backup /private/backup-$(date +%Y%m%d)
```

离线恢复使用 `haven --state-dir /var/lib/haven --mode restore-backup --backup /private/backup-DIR`，详见 [Haven 控制契约](../../docs/haven-control.md#离线备份恢复与诊断)。

### Guest 镜像滚动

1. 构建新 `guest-boot`（仅升级内核或 `sandbox-init`/`sandbox-agent` 时）和业务 guest OCI 镜像并导出 OCI layout。
2. 通过 `havenctl admin import --oci-layout ... --digest ...` 导入（内容寻址，不覆盖旧 digest）。
3. 更新 `/etc/haven/config.yaml` 中的 `warm-targets` 并 `systemctl restart haven.service`，旧实例按租约 TTL 自然退出后由 GC 回收。
