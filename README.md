<!-- prettier-ignore -->
<div align="center">

# Haven / Loom

*Single-host microVM engine and sandbox service built on Cloud Hypervisor, SQLite, EROFS, and a static Rust guest*

[![CI](https://img.shields.io/github/actions/workflow/status/woxQAQ/sandbox-101/check.yml?style=flat-square&label=CI)](https://github.com/woxQAQ/sandbox-101/actions/workflows/check.yml)
![Go 1.26.5](https://img.shields.io/badge/Go-1.26.5-00ADD8?style=flat-square&logo=go&logoColor=white)
![Rust Guest](https://img.shields.io/badge/Rust-Guest%20Workspace-DEA584?style=flat-square&logo=rust&logoColor=white)
![Linux KVM](https://img.shields.io/badge/Linux-KVM%20%2F%20Cloud%20Hypervisor-FCC624?style=flat-square&logo=linux&logoColor=black)

[中文](README.zh-CN.md) · English

[Features](#features) • [Architecture](#architecture) • [Build & Verification](#build-and-local-verification) • [Usage](#usage) • [Guest & Image](#static-guest-and-image) • [Runtime Checks](#runtime-integration-checks) • [Documentation](#documentation)

</div>

**Haven** is a single-host control plane that manages tenant sandboxes, golden builds, warm pools, leases, hibernation, checkpoints, forks, OCI/EROFS images, quotas, and garbage collection in one SQLite database. **Loom** is its in-process host-effects library driving Cloud Hypervisor, cgroup v2, Linux netlink/nftables, EROFS materialization, and AF_VSOCK without holding a control database.

> [!NOTE]
> `havenctl` speaks to Haven's synchronous business HTTP API; `havenctl admin` talks to the same daemon's peer-authenticated (`SO_PEERCRED`) management Unix socket. All host/control contracts live under [docs/README.md](docs/README.md).

## Features

- **Resource-centric SQLite control plane** — Synchronous mutating HTTP endpoints with optional `Idempotency-Key` deduplication, real-time tenant quota and host capacity aggregation, and crash-safe startup/background reconciliation.
- **Full sandbox lifecycle** — Cold boot, golden snapshot clone, pre-warmed pools, pause/resume (including transparent dataplane auto-resume), checkpoints, rollback, and 1–32 branch forks with independent writable disks and COW RAM backings.
- **Fail-closed host isolation** — Non-root Cloud Hypervisor processes verified by PID + `start_time` + cgroup v2 + `/proc/PID/maps` private COW mappings; broken objects are isolated as `quarantined` without blocking startup or other tenants.
- **Layered & merged OCI/EROFS images** — Default `layered-erofs-v1` shares immutable per-`diff_id` EROFS layer payloads across images; explicit `merged-oci-erofs-v1` builds self-contained `umoci` merged rootfs images with zero silent fallback.
- **Dual-portal static Rust guest** — Minimal musl `sandbox-init` mounts EROFS/ext4/OverlayFS and execs `systemd`; `sandbox-agent` separates host Control (`vsock:2046`) from unprivileged tenant Workload (`vsock:2048`) over length-prefixed JSON+binary framing.
- **Strict egress & secret boundary** — `none` and `proxy` keep the VM NIC off; `direct` verifies instance-bound IPv4 CIDR/flow nftables rules before enabling the NIC; host-only credentials stay in node-private `credentials/secrets/` (never in SQLite, backups, or the guest) and are injected by the host HTTPS proxy.

## Architecture

```mermaid
flowchart LR
    C[havenctl / SDK] --> B[Business HTTP]
    M[havenctl admin] --> U[Management UDS]
    B --> H[Haven Control Plane & Reconciler]
    U --> H
    H --> D[(SQLite + Private Credentials)]
    H --> L[internal/loom Host Effects]
    L --> V[Cloud Hypervisor / netlink+nftables / EROFS]
    H -->|Workload 2048| G[Rust sandbox-agent]
    L -->|Control 2046| G
```

The repository is a single root Go module (`github.com/woxQAQ/haven`), an isolated `tools/go.mod` dev-tool manifest, and a Rust Cargo workspace for the guest binaries. Public contracts and CLI/daemon entrypoints live at the root; all control-plane and host-runtime packages live under `internal/`.

| Directory | Responsibility |
| --- | --- |
| `cmd/{haven,havenctl}` | Daemon entrypoint (config, flags, `slog`, `doctor`, offline backup/restore) and business/admin CLI |
| `internal/{api,application,auth,tenant,store,sandbox,image,gc,dataplane,egress,config,errs,fsutil,syncutil,unixsock}` | Haven control plane: HTTP/UDS adapters, SQLite + credential store, lifecycle & `Reconciler`, GC, egress proxy |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | Explicit host effects: typed Cloud Hypervisor client & cgroup v2 launcher (`ch`), native netlink/nftables (`net`), OCI/EROFS materialization (`erofs`), vsock client (`guest`), and artifact storage (`storage`) |
| `guest/` | Rust guest workspace: `agent/` (`sandbox-agent`), `init/` (`sandbox-init`), and `systemd/` unit |
| `image/` | Guest boot carrier (`boot/`), systemd OCI image recipe (`Dockerfile`), and Linux kernel baseline (`kernel.config`) |
| `protocol/` | Length-prefixed JSON+binary guest wire codec (`package protocol`) |
| `sdk/` | Go business HTTP, management UDS, and guest RPC clients |
| `types/` | Shared wire DTOs and sanitized API error payloads |
| `tools/` | Isolated `tools/go.mod` pinning `github.com/woxQAQ/go-tools` (`loong`, `structfmt`) and `sqlc` |
| `deploy/host/` & `nix/` | Standard Linux host deployment units/templates and optional Nix flake/devShell/NixOS module |

## Build and local verification

### Prerequisites

- Linux with **Go** matching `go.mod` (`1.26.5`), **Rust/Cargo**, and **`just`**
- **Bash**, **Python >= 3.11**, GNU coreutils, and **`ripgrep`** for scripts
- **`golangci-lint`** for lint/formatting; **`readelf`** and GNU **`cpio`** for static guest packaging

> [!TIP]
> If you have Nix installed, `nix develop` provides the entire development and native EROFS toolchain out of the box. See [nix/README.md](nix/README.md).

### Core checks

```bash
just build                 # Build bin/{haven,havenctl} and Rust guest workspace
just test check test-race  # Go unit + component tests, Rust tests, go vet, rustfmt, clippy, race
just lint                  # Run golangci-lint across the root module
just integration           # Cross-process Go relay <-> Rust unix_fixture + black-box daemon/CLI tests
```

`just test`, `just check`, `just lint`, and `just test-race` cover the root Go module (unit tests under `internal/`, in-process control-plane component specs under `test/component/` using `test/fake`, `test/oci`, and `test/harness`) and the Rust guest workspace. None of these boot a VM.

### Code quality & SQL codegen

```bash
just check-loong           # Run pinned github.com/woxQAQ/go-tools loong (long conditions & param lists)
just fmt                   # Format with structfmt, golangci-lint fmt, and cargo fmt
just generate-sql          # Regenerate sqlc bindings from internal/store/migrations + sqlc.yaml
just check-sql             # Verify checked-in dbgen bindings match sqlc.yaml without modifying the tree
```

Generated `sqlc` bindings are checked in so ordinary builds do not require `sqlc`.

### Native EROFS verification

```bash
just test-native           # SANDBOX_REQUIRE_EROFS_TESTS=1 go test -race ./...
```

> [!NOTE]
> Quick `just test` skips native EROFS/umoci tests when host tools or privileges are absent. `just test-native` fails immediately if matching `mkfs.erofs`/`fsck.erofs` (`>=1.9.4` and `<2`), `dump.erofs`, `umoci 0.6.0`, or a C compiler are missing; full merged-layout ownership/xattr checks require effective UID 0. See [docs/image-materialization.md#validation](docs/image-materialization.md#validation).

## Usage

### Configuration & startup

Config files selected via `--config FILE` accept flat, hyphenated YAML, JSON, or TOML keys. Precedence is:

1. Explicit CLI flags
2. Prefixed environment variables (`HAVEN_`, `HAVENCTL_`, `HAVENCTL_ADMIN_`; `*_CONFIG` selects a file)
3. Selected config file
4. Defaults

Unknown or null keys, invalid bounds, incomplete TLS pairs, and unknown flags are rejected. Daemon logs go to `stderr` (`--log-level debug|info|warn|error`, `--log-format text|json`).

```bash
# Run host preflight checks (KVM, TUN, cgroup v2, nftables, image tools, COW storage, state)
haven --config /etc/haven/config.yaml --mode doctor

# First-time initialization of a new empty 0700 state directory
haven --config /private/haven.yaml --init

# Normal startup (with optional env overrides)
HAVEN_LISTEN="127.0.0.1:8888" HAVEN_LOG_FORMAT="json" haven --config /private/haven.yaml
```

> [!IMPORTANT]
> Use `--init` **only** once on a new empty private state directory. Never pass `--init` against an existing state directory.

### Business & admin CLI

```bash
# Claim a sandbox with an idempotency key and strict JSON request file
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim

# Inspect node status, import an OCI layout, or dry-run GC over the management UDS
havenctl admin status --config /private/havenctl-admin.yaml
havenctl admin import --config /private/havenctl-admin.yaml --oci-layout /private/oci --digest 'sha256:<manifest-hex>'
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

> [!NOTE]
> Mutation commands (`tenant`, `credentials`, `claim`, `build`, `configure`, `rollback`) and generic management `request` require `--request-file FILE`, while `renew`, `fork`, and `fork-checkpoint` accept it optionally. Files must contain one JSON value (`<= 1 MiB`), reject unknown fields, and `havenctl` never reads `stdin`. Run `havenctl --help` or `havenctl admin --help` for all options.

## Static guest and image

```bash
# Build the reproducible guest boot carrier (pinned Linux kernel + static musl sandbox-init/agent)
just boot-image

# Build the systemd guest OCI image on top of the boot carrier
just image

# Or build/package standalone static guest binaries into build/guest/ (for VM E2E suites)
just guest
just package-guest /absolute/path/to/static-binaries
```

`image/boot/Dockerfile` builds the pinned guest kernel (`image/boot/kernel-version`, `image/boot/kernel-sha256`, `image/kernel.config`), static musl `sandbox-init` (`initramfs`), and `sandbox-agent` into a `scratch` carrier image (`guest-boot`), which `image/Dockerfile` consumes via `COPY --from=boot`. Export the OCI layout and import it with `havenctl admin import --oci-layout PATH --digest DIGEST`.

- **`layered-erofs-v1` (default)** — Shares immutable per-layer EROFS payloads with a per-image metadata image.
- **`merged-oci-erofs-v1` (explicit)** — Isolated `umoci` merged materialization. Published digest/layout identities are immutable and never fall back across profiles.

## Runtime integration checks

Read [scripts/README.md](scripts/README.md) before running kernel-boundary or VM suites.

| Command | Layer | What it verifies |
| --- | --- | --- |
| `just kernel-capture-isolation` | L2 Kernel | Cross-UID snapshot capture isolation in fresh user/mount/PID namespaces |
| `just kernel-host-policy` | L2 Kernel | Netlink/nftables SNAT & flow limits plus cgroup v2 hard limits in delegated user units |
| `just e2e-guest-image <materials> <rootfs>` | L4 KVM E2E | Both OCI layouts in Cloud Hypervisor: metadata, xattrs/ACLs/caps, guest RPC, snapshot COW restore |
| `just e2e-runtime <materials> <oci> [dir]` | L4 KVM E2E | Private Haven daemon: live SIGKILL restart adoption, full lifecycle, warm pools, direct TAP TCP, HTTPS proxy secret injection |
| `just e2e-external` | L4 KVM E2E | Sandbox lifecycle against a caller-provisioned deployment (`SANDBOX_E2E_*`) |

```bash
# L2 · Kernel/namespace boundary checks (no daemon, no VM)
just kernel-capture-isolation
just kernel-host-policy

# L4 · Real-KVM / Cloud Hypervisor E2E suites
just e2e-guest-image /absolute/path/to/materials /absolute/path/to/rootfs
SANDBOX_RUNTIME_IO_MAX="$HAVEN_IO_MAX" \
  just e2e-runtime /absolute/path/to/materials /absolute/path/to/oci /private/new-runtime
```

> [!IMPORTANT]
> VM suites require `/dev/kvm`, the pinned static Cloud Hypervisor binary & receipt, matching kernel, complete guest systemd rootfs, packaged guest binaries, and artifact storage where `stat(2)` and `/proc/PID/maps` report identical device/inode identity. Missing prerequisites fail the run rather than skipping.

## Persistence and security boundaries

- **Restart adoption & fault isolation** — On restart, `Reconciler` probes live VMMs by PID + `start_time` + cgroup, adopts live instances, preserves state on uncertain probes (`ErrUnknown`), and quarantines broken individual objects without blocking startup or other tenants.
- **Snapshots, backup & GC** — Captures create independent writable disks and immutable RAM backings retained while clones reference them. Offline `haven --mode backup` takes the exclusive writer lock, snapshots `haven.db` via `VACUUM INTO`, and writes a SHA-256 manifest (excluding third-party secrets; disks/RAM are backed up separately). GC reclaims tombstoned (`deleting`) and unreferenced artifacts after confirming no live process/reference and verifying controlled-root path confinement without symlink escape.
- **Network & credentials** — `none`/`proxy` keep the NIC off; `direct` requires verified IPv4 CIDR/flow rules before enabling the NIC. Hostname allowlists and credential injection require `proxy`; secret values live solely in node-private `credentials/secrets/` referenced by immutable version ID.
- **Current scope boundaries** — Preview uses signed URL paths without per-sandbox browser origins. File watch, cross-node recovery, remote snapshot archives, and gossip placement are outside the current single-host scope.

## Documentation

Start with the [documentation index](docs/README.md) for full contracts and runbooks:

| Topic | Document |
| --- | --- |
| Resource & control-plane architecture | [docs/architecture.md](docs/architecture.md) |
| Sandbox lifecycle, pools, quotas & dataplane | [docs/sandbox-architecture.md](docs/sandbox-architecture.md) |
| Persistence, snapshots, reconciler, GC & backup | [docs/engine-integration.md](docs/engine-integration.md) |
| Business HTTP API, auth, SDK & Preview | [docs/sandbox-api.md](docs/sandbox-api.md) |
| Daemon startup, config, management UDS & `doctor` | [docs/haven-control.md](docs/haven-control.md) |
| OCI/EROFS materialization & native validation | [docs/image-materialization.md](docs/image-materialization.md) |
| Direct IPv4 CIDR/flow policy contract | [docs/network-policy.md](docs/network-policy.md) |
| Host egress proxy & secret injection | [internal/egress/README.md](internal/egress/README.md) |
| Guest wire protocol & Rust guest contract | [protocol/README.md](protocol/README.md) · [guest/README.md](guest/README.md) |
| Standard Linux host deployment & Nix entrypoint | [deploy/host/README.md](deploy/host/README.md) · [nix/README.md](nix/README.md) |
| Test runners & historical verification records | [scripts/README.md](scripts/README.md) · [docs/verification-history.md](docs/verification-history.md) |
