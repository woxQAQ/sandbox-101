# Silo 启动、协议与管理入口

构建产物为 `bin/silo` 与 `bin/siloctl`。Silo 独占 `silo.db`、`writer.lock` 与 `credentials/` 目录；`internal/host/` 为同进程显式效果库。

## 启动与配置

配置优先级为显式 flag → 环境变量（`SILO_` / `SILOCTL_`）→ 配置文件（YAML/JSON/TOML）→ 默认值，未知字段拒绝启动。

首次初始化空私有状态目录使用 `--init`：

```nu
silo serve --state-dir /private/silo-state --socket /private/silo-run/management.sock --listen 127.0.0.1:7777 --root-token-file /private/root.token --init
```

后续启动移除 `--init`。`warm-targets` 可在配置文件或通过 `--warm-target VCPUSxMEMORY_MIBxDISK_MIB/<IMAGE_DIGEST|TEMPLATE_ID>=COUNT` / `SILO_WARM_TARGETS` 配置。

## 业务 HTTP 与本地管理 UDS

- **业务 HTTP**：同步 REST 路由见 [Sandbox API](sandbox-api.md)。可选通过 `--e2b-listen` / `e2b-templates` 开启宿主机 E2B 协议兼容端口（未配置时默认关闭），详见 [RFC 0003](rfc/0003-e2b-compat-and-polyglot-sdks.md)。
- **本地管理 UDS**（Linux `SO_PEERCRED` 仅允许同 daemon UID 或 root）：
  - `GET /v1/status`：查询节点状态（含 `draining` 与 `quarantined_sandboxes`/`quarantined_vms` 计数）；
  - `POST /v1/manage`：支持 `import`（同步导入 OCI 镜像返回 `ImageInfo`）、`gc`（同步执行或 `--dry-run` 返回 `GCReport`）与 `quarantine`（`list` / `inspect` / `purge` 管理隔离对象，即使节点处于 `draining` 也可执行；`purge` 默认核验所有归属 cgroup scope 无活进程后安全清理，显式 `--force` 时先终止残留进程再回收目录、网络、cgroup 与 DB 行并释放宿主容量）。

```nu
siloctl status --socket /private/silo-run/management.sock
siloctl image import team/silo-guest:v1 ./guest.tar
siloctl image import team/silo-guest:v2 ./guest.tar.gz
siloctl image import --socket /private/silo-run/management.sock --oci-layout /private/oci --digest 'sha256:<manifest-digest>'
siloctl gc --socket /private/silo-run/management.sock --dry-run
siloctl gc --socket /private/silo-run/management.sock
siloctl quarantine list --socket /private/silo-run/management.sock
siloctl quarantine inspect --socket /private/silo-run/management.sock vm vm-xxx
siloctl quarantine purge --socket /private/silo-run/management.sock vm vm-xxx
siloctl quarantine purge --socket /private/silo-run/management.sock sandbox sb-xxx --force
```

## 离线备份、恢复与诊断

```nu
silo backup --state-dir /private/silo-state /private/metadata-backup
silo restore-backup --state-dir /private/new-state /private/metadata-backup
silo doctor --config /etc/silo/config.yaml
silo egress-ca export --state-dir /private/silo-state > /private/egress-root-ca.pem
silo egress-ca rotate --state-dir /private/silo-state
silo preview-key rotate --state-dir /private/silo-state
```

- `backup` 持有 `writer.lock`，经 `VACUUM INTO` 导出 `silo.db` 并复制 `credentials/sandboxes/` 与 `backup.json` 摘要清单（排除 `credentials/secrets/`、`credentials/pki/` 与 `credentials/preview/`）。
- `restore-backup` 核对 `backup.json` 摘要后恢复到新的空私有目录；恢复完成后可直接启动。
- `doctor` 输出结构化 JSON 报告（`{ok, checks}`），一次性复用 `internal/host` 真实校验执行全部宿主预检：`hypervisor`（静态 ELF + revision + `cloud-hypervisor.json`）、`devices`（KVM API 12、TUN、pidfd 及以 `vmm-uid`/`vmm-gid` 实测打开设备）、`cgroup`（`/sys/fs/cgroup/silo` 控制器与 `io-max`）、`network`（`ip_forward=1` 与 netlink `inet sandbox_engine` sets）、`image-tools`（`mkfs.ext4`、`mkfs.erofs`/`fsck.erofs`）、`storage`（`0700` 权限、非网络文件系统、`stateDir`/`vms/`/`snapshots/` 同文件系统无符号链接与跨目录 hardlink、`FICLONE` reflink 探测及真实 1-page `MAP_PRIVATE` COW 设备身份探测）与 `state`（未初始化状态，或已初始化 SQLite `quick_check`/`foreign_key_check` 与持久引用指向的 `ready` 快照完整内容摘要校验，单独统计无引用残留，兼容 `sparse-sha256-v1:` 与 `sha256:`）；任意项失败时退出码为 1。
- 出网 MITM PKI 默认在 `<state-dir>/credentials/pki/` 持久化管理 Root CA 与节点级 Intermediate CA（也可通过 `--egress-root-ca` / `--egress-intermediate-cert` / `--egress-intermediate-key` 使用离线 Root CA）。`egress-ca export` 仅导出公钥 Root CA PEM（可用于 `just image egress_root_ca=...` 预埋入基础镜像系统信任库）；`egress-ca rotate` 在保持 Root CA 不变的前提下轮换节点 Intermediate CA。
- Preview 签名密钥零配置持久化在 `<state-dir>/credentials/preview/keys.json`（目录 `0700`、文件 `0600`，不入 SQLite 或离线备份），支持主/备双密钥窗口：新签发 URL 始终使用当前主密钥，验签同时接受主密钥与上一轮备份密钥；`preview-key rotate` 在 `writer.lock` 下生成新主密钥并将旧主密钥降级为备份密钥以实现无感轮换（连续执行两次可立即彻底吊销旧密钥）。
- 出网审计日志落在 `<state-dir>/audit/`（活跃段 `audit.jsonl`，只读归档段 `audit-000000000000000N.jsonl`），按 `--audit-max-bytes`（默认 16 MiB）轮转并按 `--audit-max-archives`（默认 16 份）与可选 `--audit-max-age`（默认 0 不按时间淘汰）在轮转、启动与周期维护时自动清理最旧归档（始终至少保留最新 1 份归档以维系重启后的单调递增编号）。

## 镜像归档导入

`siloctl image import NAME[:TAG] ARCHIVE` 通过本地管理 socket 传递绝对路径。daemon 必须能读取该文件。可用 `--socket` 指定管理 socket。支持 OCI layout tar 和 `docker save` tar，按内容识别 gzip，拒绝目录。`docker export` 的裸 rootfs tar 缺少镜像元数据。单镜像归档可指定新名称，多镜像归档应指定能唯一选中目标镜像的名称。

导入成功后，同名引用指向新的 digest，已交付的 Sandbox 保持原 digest。名称在节点范围共享。本地 OCI layout 目录同样通过 `siloctl image import --oci-layout DIR --digest DIGEST` 导入。

## Schema 演进

开发阶段 `user_version` 固定为 0，表结构维护在 [000000_baseline.up.sql](../internal/migration/000000_baseline.up.sql)。打开已有库时由 `internal/migration` 校验 `application_id` 与 `user_version`，防止覆盖无关数据库。旧开发库即使版本号相同，也不会自动更新表结构。详见 [store 契约](../internal/store/README.md)。
