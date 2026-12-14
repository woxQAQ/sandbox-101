<!-- prettier-ignore -->
<div align="center">

# Silo

*Single-host microVM engine and sandbox service built on Cloud Hypervisor, SQLite, EROFS, and a static Rust guest*

[![CI](https://img.shields.io/github/actions/workflow/status/woxQAQ/sandbox-101/check.yml?style=flat-square&label=CI)](https://github.com/woxQAQ/sandbox-101/actions/workflows/check.yml)
![Go 1.26.5](https://img.shields.io/badge/Go-1.26.5-00ADD8?style=flat-square&logo=go&logoColor=white)
![Rust Guest](https://img.shields.io/badge/Rust-Guest%20Workspace-DEA584?style=flat-square&logo=rust&logoColor=white)
![Linux KVM](https://img.shields.io/badge/Linux-KVM%20%2F%20Cloud%20Hypervisor-FCC624?style=flat-square&logo=linux&logoColor=black)

[中文](README.zh-CN.md) · English

</div>

**Silo** is a single-host control plane that manages tenant sandboxes, boot caches, warm pools, leases, hibernation, checkpoints, forks, OCI/EROFS images, quotas, and garbage collection in one SQLite database. Its stateless in-process host-effects library (`internal/host/`) drives Cloud Hypervisor, cgroup v2, Linux netlink/nftables, EROFS materialization, and `AF_VSOCK`. Tenant workloads use Silo's synchronous business HTTP API and Go `sdk`, while `siloctl` talks to the daemon's peer-authenticated (`SO_PEERCRED`) local management Unix socket.

## Features

- **Resource-centric SQLite control plane** — Synchronous mutating HTTP endpoints with optional `Idempotency-Key` deduplication, real-time tenant quota and host capacity aggregation, and crash-safe startup/background reconciliation.
- **Full sandbox lifecycle** — Cold boot, boot cache clones, pre-warmed pools, pause/resume (including transparent dataplane auto-resume), templates, checkpoints, and 1–32 branch forks with independent writable disks and immutable COW RAM backings.
- **Fail-closed host isolation** — Non-root Cloud Hypervisor processes verified by PID, `start_time`, cgroup v2, and `/proc/PID/maps` private COW mappings; uncertain probes (`ErrUnknown`) preserve live state, and broken objects are isolated as `quarantined` without blocking startup or other tenants.
- **Layered & merged OCI/EROFS images** — Default `layered-erofs-v1` shares immutable per-`diff_id` EROFS layer payloads across images; explicit `merged-oci-erofs-v1` builds self-contained `umoci` rootfs images with zero silent fallback across profiles.
- **Dual-portal static Rust guest** — Minimal musl `sandbox-init` mounts EROFS/ext4/OverlayFS and execs `systemd`; `sandbox-agent` isolates host Control (`vsock:2046`) from unprivileged tenant Workload (`vsock:2048`) over length-prefixed JSON+binary framing.
- **Strict egress & secret boundary** — `none` and `proxy` keep the VM NIC off; `direct` verifies instance-bound IPv4 CIDR/flow nftables rules before enabling the NIC. Hostname allowlists and secret injection require `proxy`; third-party secrets live solely in node-private `credentials/secrets/` (never in SQLite, backups, or the guest).

## Architecture

```mermaid
flowchart LR
    C[HTTP Clients / Go SDK] --> B[Business HTTP]
    M[siloctl] --> U[Management UDS]
    B --> H[Silo Control Plane & Reconciler]
    U --> H
    H --> D[(SQLite + Private Credentials)]
    H --> L[internal/host Host Effects]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H -->|Workload 2048| G[Rust sandbox-agent]
    L -->|Control 2046| G
```

The repository contains one root Go module (`github.com/woxQAQ/silo`), an isolated `tools/go.mod` dev-tool manifest, and a Rust Cargo workspace for the guest binaries.

| Path | Responsibility |
| --- | --- |
| `cmd/{silo,siloctl}` | Daemon entrypoint (`serve`, `doctor`, offline `backup`/`restore-backup`, PKI/key rotation) and local management UDS CLI (`status`, `image`, `gc`, `quarantine`) |
| `internal/` | Silo control plane: HTTP/UDS API, auth, tenants, SQLite store, lifecycle & `Reconciler`, images, GC, dataplane, egress proxy |
| `internal/host/` | Explicit host effects: Cloud Hypervisor & cgroup v2 (`ch`), netlink/nftables (`net`), OCI/EROFS (`erofs`), vsock (`guest`), storage (`storage`) |
| `guest/` | Rust guest workspace: `sandbox-agent`, `sandbox-init`, and `systemd` unit |
| `image/` | Guest boot carrier (`boot/`), systemd OCI image (`Dockerfile`), and kernel baseline (`kernel.config`) |
| `protocol/`, `sdk/`, `types/` | Guest wire codec (with shared golden test vectors), Go / Python (`sdk/python/`) / JS (`sdk/js/`, Node & Bun) clients, and shared wire DTOs/errors |
| `test/` | In-process component specs, cross-process integration tests, and KVM E2E suites |
| `tools/` | Isolated `tools/go.mod` pinning `funclen`, `loong`, `structfmt`, and `sqlc` |
| `deploy/host/`, `nix/` | Linux host deployment units/templates and optional Nix flake/devShell/NixOS module |

## Build and local verification

Requires Linux with Go `1.26.5` (matching `go.mod`), Rust/Cargo, `just`, Bash, Python >= 3.11, GNU coreutils, `ripgrep`, and `golangci-lint` (plus `readelf` and GNU `cpio` for static guest packaging). If you use Nix, `nix develop` provides the full development and native EROFS toolchain — see [nix/README.md](nix/README.md).

```bash
# Build & core test suites (no VM required)
just build                 # Build bin/{silo,siloctl} and Rust guest workspace
just test check test-race  # Go unit/component tests, Rust tests, go vet, rustfmt, clippy, race
just lint                  # Run golangci-lint across the root module
just integration           # Cross-process Go relay <-> Rust unix_fixture + black-box daemon/CLI tests

# Formatting, static checks & SQL codegen (generated sqlc bindings are checked in)
just fmt                   # Format with structfmt, golangci-lint fmt, and cargo fmt
just check-loong           # Run pinned go-tools loong (long conditions & param lists)
just check-funclen         # Run pinned go-tools funclen (long functions & methods)
just generate-sql          # Regenerate sqlc bindings from internal/migration + sqlc.yaml
just check-sql             # Verify checked-in dbgen bindings match sqlc.yaml

# Native EROFS / umoci verification
just test-native           # SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./...
```

`just test` skips native EROFS/umoci tests when host tools or privileges are absent; `just test-native` fails immediately unless matching `mkfs.erofs`/`fsck.erofs` (`>=1.9.4` and `<2`), `dump.erofs`, `umoci 0.6.0`, and a C compiler are present (full merged-layout ownership/xattr checks also require UID 0). See [docs/image-materialization.md#validation](docs/image-materialization.md#validation).

## Usage

Config files passed via `--config FILE` accept flat, hyphenated YAML, JSON, or TOML keys with strict validation (precedence: CLI flags > `SILO_`/`SILOCTL_` env vars > config file > defaults). Logs write to `stderr` (`--log-level`, `--log-format`). See [docs/silo-control.md](docs/silo-control.md) for the full configuration and control contract.

```bash
# Host preflight check (KVM, TUN, cgroup v2, nftables, image tools, COW storage, state)
silo doctor --config /etc/silo/config.yaml

# First-time initialization of a new empty 0700 state directory (run once only)
silo serve --config /private/silo.yaml --init

# Normal startup (with optional env overrides)
SILO_LISTEN="127.0.0.1:8888" SILO_LOG_FORMAT="json" silo serve --config /private/silo.yaml
```

> [!IMPORTANT]
> Never pass `--init` against an existing state directory.

```bash
# Local management Unix socket (SO_PEERCRED)
siloctl status --config /private/siloctl.yaml
siloctl image import team/silo-guest:v1 ./guest.tar.gz --config /private/siloctl.yaml
siloctl image import --config /private/siloctl.yaml --oci-layout /private/oci --digest 'sha256:<manifest-hex>'
siloctl gc --config /private/siloctl.yaml --dry-run
siloctl quarantine list --config /private/siloctl.yaml
```

Run `silo --help` or `siloctl --help` for all commands and flags. Business HTTP operations (`claim`, `templates`, `checkpoints`, `fork`, `exec`, etc.) are served over HTTP and wrapped by the Go `sdk` package.

## Static guest and image

```bash
just boot-image                                    # Reproducible boot carrier (pinned kernel + static musl init/agent)
just image                                         # Systemd guest OCI image on top of the boot carrier
just guest                                         # Standalone static musl guest binaries -> build/guest/
just package-guest /absolute/path/to/binaries      # Package prebuilt static guest binaries -> build/guest/
```

`image/boot/Dockerfile` builds the pinned guest kernel (`image/boot/kernel-version`, `image/boot/kernel-sha256`, `image/kernel.config`), static musl `sandbox-init` (`initramfs`), and `sandbox-agent` into a `scratch` carrier image (`guest-boot`), which `image/Dockerfile` consumes via `COPY --from=boot`. Export the resulting OCI layout or archive and import it via `siloctl image import`. See [guest/README.md](guest/README.md) and [docs/image-materialization.md](docs/image-materialization.md).

## Runtime integration checks

Read [scripts/README.md](scripts/README.md) before running kernel-boundary or VM suites.

| Command | Layer | What it verifies |
| --- | --- | --- |
| `just kernel-capture-isolation` | L2 Kernel | Cross-UID snapshot capture isolation in fresh user/mount/PID namespaces |
| `just kernel-host-policy` | L2 Kernel | Netlink/nftables SNAT & flow limits plus cgroup v2 hard limits in delegated user units |
| `just e2e-guest-image <materials> <rootfs>` | L4 KVM E2E | Both OCI layouts in Cloud Hypervisor: metadata, xattrs/ACLs/caps, guest RPC, snapshot COW restore |
| `just e2e-runtime <materials> <oci> [dir]` | L4 KVM E2E | Private Silo daemon: `SIGKILL` live adoption, full lifecycle, warm pools, direct TAP TCP, HTTPS proxy secret injection (`SANDBOX_RUNTIME_IO_MAX` supported) |
| `just e2e-external` | L4 KVM E2E | Sandbox lifecycle against a caller-provisioned deployment (`SANDBOX_E2E_*`) |

VM suites require `/dev/kvm`, the pinned static Cloud Hypervisor binary and receipt, matching kernel, complete guest systemd rootfs, packaged guest binaries, and storage where `stat(2)` and `/proc/PID/maps` report identical device/inode identity. Missing inputs fail the run rather than skipping.

## Scope and boundaries

- **Offline backup & GC** — `silo backup` takes the exclusive writer lock, snapshots `silo.db` via `VACUUM INTO`, and writes a SHA-256 manifest (excluding third-party secrets; disks and RAM backings are backed up separately). GC reclaims tombstoned (`deleting`) and unreferenced artifacts after confirming no active process/reference and verifying controlled-root path confinement without symlink escape.
- **Current scope** — Single-host only. Preview uses signed URL paths without per-sandbox browser origins. File watch, cross-node recovery, remote snapshot archives, and gossip placement are outside the current scope.

## Documentation

Start with [docs/README.md](docs/README.md) for the full documentation index:

| Topic | Document |
| --- | --- |
| Resource & control-plane architecture | [docs/architecture.md](docs/architecture.md) |
| Sandbox lifecycle, pools, quotas & dataplane | [docs/sandbox-architecture.md](docs/sandbox-architecture.md) |
| Persistence, snapshots, reconciler, GC & backup | [docs/engine-integration.md](docs/engine-integration.md) |
| Business HTTP API, auth, SDK & Preview | [docs/sandbox-api.md](docs/sandbox-api.md) |
| Daemon startup, config, management UDS & `doctor` | [docs/silo-control.md](docs/silo-control.md) |
| OCI/EROFS materialization & native validation | [docs/image-materialization.md](docs/image-materialization.md) |
| Direct IPv4 CIDR/flow policy contract | [docs/network-policy.md](docs/network-policy.md) |
| Host egress proxy & secret injection | [internal/egress/README.md](internal/egress/README.md) |
| Guest wire protocol & Rust guest contract | [protocol/README.md](protocol/README.md) · [guest/README.md](guest/README.md) |
| Linux host deployment & Nix entrypoint | [deploy/host/README.md](deploy/host/README.md) · [nix/README.md](nix/README.md) |
| Test runners & historical verification records | [scripts/README.md](scripts/README.md) · [docs/verification-history.md](docs/verification-history.md) |
