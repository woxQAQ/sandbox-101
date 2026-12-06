# Haven 启动、协议与管理入口

构建产物为 `bin/haven` 与 `bin/havenctl`。Haven 独占 `haven.db`、`writer.lock` 与 `credentials/` 目录；Loom 为同进程显式效果库。

## 启动与配置

配置优先级为显式 flag → 环境变量（`HAVEN_` / `HAVENCTL_` / `HAVENCTL_ADMIN_`）→ 配置文件（YAML/JSON/TOML）→ 默认值，未知字段拒绝启动。

首次初始化空私有状态目录使用 `--init`：

```nu
haven --state-dir /private/haven-state --socket /private/haven-run/management.sock --listen 127.0.0.1:7777 --root-token-file /private/root.token --init
```

后续启动移除 `--init`。`warm-targets` 可在配置文件或通过 `--warm-target TENANT/SNAPSHOT=COUNT` / `HAVEN_WARM_TARGETS` 配置。

## 业务 HTTP 与本地管理 UDS

- **业务 HTTP**：同步 REST 路由见 [Sandbox API](sandbox-api.md)。
- **本地管理 UDS**（Linux `SO_PEERCRED` 仅允许同 daemon UID 或 root）：
  - `GET /v1/status`：查询节点状态；
  - `POST /v1/manage`：支持 `import`（同步导入 OCI 镜像返回 `ImageInfo`）与 `gc`（同步执行或 `--dry-run` 返回 `GCReport`）。

```nu
havenctl admin status --socket /private/haven-run/management.sock
havenctl admin import --socket /private/haven-run/management.sock --oci-layout /private/oci --digest 'sha256:<manifest-digest>'
havenctl admin gc --socket /private/haven-run/management.sock --dry-run
havenctl admin gc --socket /private/haven-run/management.sock
```

## 离线备份、恢复与诊断

```nu
haven --state-dir /private/haven-state --mode backup --backup /private/metadata-backup
haven --state-dir /private/new-state --mode restore-backup --backup /private/metadata-backup
haven --config /etc/haven/config.yaml --mode doctor
```

- `backup` 持有 `writer.lock`，经 `VACUUM INTO` 导出 `haven.db` 并复制 `credentials/sandboxes/` 与 `backup.json` 摘要清单（排除 `credentials/secrets/`）。
- `restore-backup` 核对 `backup.json` 摘要后恢复到新的空私有目录；恢复完成后可直接启动。
- `doctor` 输出结构化 JSON 报告（`{ok, checks}`），一次性复用 Loom 真实校验执行全部宿主预检：`hypervisor`（静态 ELF + revision + `cloud-hypervisor.json`）、`devices`（KVM API 12、TUN、pidfd 及以 `vmm-uid`/`vmm-gid` 实测打开设备）、`cgroup`（`/sys/fs/cgroup/haven` 控制器与 `io-max`）、`network`（`ip_forward=1` 与 netlink `inet sandbox_engine` sets）、`image-tools`（`mkfs.ext4`、`mkfs.erofs`/`fsck.erofs`）、`storage`（`0700` 权限、非网络文件系统及真实 1-page `MAP_PRIVATE` COW 设备身份探测）与 `state`（未初始化状态或已初始化 SQLite 完整性校验）；任意项失败时退出码为 1。

## Schema 演进

开发阶段 `user_version` 固定为 0，表结构维护在 [000000_baseline.up.sql](../internal/store/migrations/000000_baseline.up.sql)。打开已有库时校验 `application_id` 与 `user_version`，防止覆盖无关数据库。详见 [store 契约](../internal/store/README.md)。
