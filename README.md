# Haven / Loom

[中文](README.zh-CN.md) · English

A single-host microVM engine and sandbox service implementing the [resource architecture](docs/architecture.md) and [sandbox architecture](docs/sandbox-architecture.md). Start with the [documentation index](docs/README.md) for contracts and deployment.

Haven owns tenant and resource workflows in one SQLite store: golden builds, warm pools, leases, hibernation, checkpoints, fork, images, VM generations, cleanup and accounting. Loom performs explicit Cloud Hypervisor, Linux and filesystem effects without a control database. `havenctl` uses the business HTTP API; `havenctl admin` uses the same daemon's private management socket. The Rust guest separates System, Admin and unprivileged Workload RPC; a small Rust PID 1 mounts the EROFS/ext4/OverlayFS root and execs systemd.

## Workspace

The repository is a single root Go module (`github.com/woxQAQ/haven`) plus an isolated `tools/` dev-tool module and a Rust Cargo workspace for the guest binaries. Only published public contracts and entrypoints live at the repository root; all Haven control-plane and Loom host-runtime packages live under `internal/`. Haven's `internal/application.App` composes `image`, `machine`, `sandbox` (via `sandbox.System`), `supply`, `dataplane`, `gc`, `auth`, and `tenant` capabilities under one shared `internal/workflow.Runtime` and a single declarative step registry (`StoreValidation` + `Reconciler`).

| Directory | Responsibility |
|---|---|
| `cmd/{haven,havenctl}` | Daemon entrypoint (config, flags, `slog` setup) and business/admin CLI (flags, JSON file I/O) |
| `internal/{api,application,auth,tenant,workflow,store,machine,sandbox,supply,image,gc,dataplane,egress,config,errs,fsutil,unixsock}` | Durable Haven control plane, HTTP/UDS adapters, SQLite + credential store, acyclic domain workflows, unified step registry & recovery |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | Explicit host effects: typed Cloud Hypervisor client & cgroup v2 launcher (`ch`), native netlink/nftables networking (`net`), OCI/EROFS materialization (`erofs`), unified Admin/System/Workload vsock client (`guest`), and inode-pinned artifact storage (`storage`) |
| `guest/` | Rust guest binaries (`agent/`, `init/`, `systemd/`) |
| `image/` | Guest VM image build recipe (`Dockerfile`) and required Linux kernel config (`kernel.config`) |
| `protocol/` | Length-prefixed JSON+binary guest wire frame codec (`package protocol`) |
| `sdk/` | Business and management clients, guest RPC |
| `types/` | Shared wire data, including sanitized error payloads |
| `tools/` | Pinned development tools, including `calltree`, `longcond`, `sqlfmt`, `structfmt`, and `sqlc` |

Daemon configuration and `slog` initialization live in `cmd/haven/{config,logging}.go`; CLI settings, flag parsing, and strict JSON I/O live in `cmd/havenctl/`. Shared file/env/flag decoding lives in `internal/config`.

## Build and local verification

Use Linux with Go matching `go.mod`, Rust/Cargo, and `just`. Scripts also need Bash, Python >=3.11, GNU coreutils and ripgrep; binary checks need file and binutils. Lint and formatting need golangci-lint. Prepare these tools on `PATH`, or use the [optional Nix shell](nix/README.md). Ordinary builds do not initialize or modify `references/` submodules.

```nu
just build
just test check test-race
just lint
just integration
just smoke
```

Binaries go to `bin/{haven,havenctl}`. Test, vet, lint and race recipes cover the root Go module, `tools/`, and the Rust guest workspace. `just test-race` retains the 10-minute per-package timeout. `just integration` builds the actual Rust Unix fixture and tests Haven/SQLite, HTTP and guest RPC. `just smoke` starts one real daemon in private state and checks both CLI entry points, writer exclusion, configuration, restart, GC and offline backup. Neither boots a VM.

`just check-funcparams` runs the pinned Go function parameter detector from the tools module. It reports functions with at least five parameters across the repository while excluding generated sqlc code. Findings exit with status 1; scan errors exit with status 2. Extra detector flags can be passed as `just check-funcparams -min 8 -output json`.

Haven's version-zero development baseline is the shared SQL input for runtime initialization and sqlc (`sqlc.yaml` at repo root). After changing domain SQL, run `just generate-sql` and `just check-sql`; generated bindings are checked in, so ordinary builds do not need sqlc. The check generates in a private temporary directory and detects missing, changed and unexpected files. See [store migrations](internal/store/README.md) for version and transaction boundaries.

Quick tests may skip native checks when tools or ownership privileges are unavailable. `just test-native` requires EROFS coverage and emits Go test JSON with the existing race/count=1/300s settings. The native gate additionally requires actual shared/merged materialization and GC pass events:

```nu
python3 -I scripts/check-native-gate.py --negative
python3 -I scripts/check-native-gate.py
```

Required tools include matching mkfs/fsck.erofs >=1.9.4 and <2, dump.erofs, umoci 0.6.0 and a C compiler. Image tools execute directly; full merged/metadata validation requires effective UID 0 and native ownership/xattr support. The gate never installs tools or elevates privileges. The negative run uses a private PATH without mkfs.erofs. Logs and original exit codes go to fresh `build/native-gate/run.*` directories. See [native verification](docs/image-materialization.md#validation).

## HTTP and configuration

Haven serves business HTTP and a private management UDS. Files selected with `--config FILE` accept flat, hyphenated YAML/JSON/TOML keys. Precedence is explicit flags → prefixed environment → selected file → defaults. Prefixes are `HAVEN_`, `HAVENCTL_` and `HAVENCTL_ADMIN_`; `_CONFIG` selects a file. Unknown/null keys, invalid numeric bounds, incomplete TLS and retired flags are rejected.

```nu
haven --config /private/haven.yaml
with-env {HAVEN_LISTEN: "127.0.0.1:8888", HAVEN_LOG_FORMAT: "json"} {
    haven --config /private/haven.yaml
}
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

Business intents (`tenant`, `claim`, `build`, `change ID`, `fork-checkpoint ID`) and generic management `request` use an explicit `--request-file FILE`. Each file must contain one JSON value, at most 1 MiB, with no unknown fields. Stdin is never read. Simple management commands use named flags. Keep tokens and secret-bearing request files private. Daemon logs go to stderr; `--log-level` accepts debug/info/warn/error and `--log-format` accepts text/json.

Use `--init` only for the first start in a new empty private state directory. Full startup, HTTP, management and recovery contracts are in [Haven control](docs/haven-control.md). Deployment examples: [daemon](deploy/host/haven.example.yaml), [service](deploy/host/haven.service), [havenctl](deploy/client/havenctl.example.yaml), [havenctl admin](deploy/client/havenctl-admin.example.yaml).

## Static guest and image

```nu
just GUEST_TARGET=x86_64-unknown-linux-musl guest
# Package prepared static binaries instead of compiling them.
just GUEST_ARTIFACT_DIR=/absolute/path/to/static-binaries guest
```

Guest builds need Rust musl support, readelf and GNU cpio. Packaging rejects dynamic executables and produces `build/guest/{sandbox-agent,sandbox-init,initramfs}`. See the [guest contract](guest/README.md). With a kernel and matching `build/kernel.config` satisfying [built-in driver requirements](image/kernel.config), `just image` builds the systemd guest image. Import its exported OCI layout using `havenctl admin import --key KEY --oci-layout PATH --digest DIGEST`.

Default `layered-erofs-v1` shares immutable layer payloads. Explicit `merged-oci-erofs-v1` uses an isolated umoci materializer. Published digest/materialization identity is fixed; invalid data never silently falls back to another profile.

## Runtime integration checks

Read [runner inputs and boundaries](scripts/README.md) before native, cross-UID or VM runs. Guest image tests need the pinned static VMM, matching kernel, complete guest systemd userspace, packaged guest, usable `/dev/kvm` and namespaces/mappings. Artifact storage must expose matching stat and `/proc/PID/maps` device identities.

```nu
bash scripts/prepare-vm-materials.sh /absolute/path/to/materials
just VM_MATERIALS_DIR=/absolute/path/to/materials GUEST_ROOTFS_DIR=/absolute/path/to/rootfs GUEST_IMAGE_ARTIFACTS_DIR=/dev/shm/haven-guest-image guest-image-e2e
just host-policy-e2e
with-env {SANDBOX_RUNTIME_IO_MAX: $env.HAVEN_IO_MAX} {
    just VM_MATERIALS_DIR=/absolute/path/to/materials RUNTIME_OCI_LAYOUT=/absolute/path/to/oci RUNTIME_ARTIFACTS_DIR=/private/new-runtime runtime-e2e
}
```

`guest-image-e2e` boots both OCI layouts and checks guest file metadata and snapshot recovery. `host-policy-e2e` checks Linux network policy and cgroup limits using TUN, networking tools and a delegated user systemd manager. `runtime-e2e` starts a private Haven daemon and exercises VM provisioning, restart adoption and guest TCP. It also needs bindfs, `/dev/fuse`, subordinate UID/GID mappings and an explicit block-device I/O budget. `just privileged-e2e` exercises the sandbox lifecycle on a private deployment selected through `SANDBOX_E2E_*`. Missing required inputs fail the run. See [historical test results](docs/verification-history.md).

## Persistence and current boundaries

Accepted operations retain fixed requests, idempotency identities and terminal results. Canceling a wait does not cancel accepted work. Unknown effects retain resources and charges until trusted inspection proves retirement. Captures use independent disks and immutable RAM backings retained while clones reference them.

Offline metadata backup includes a SQLite snapshot and re-deliverable credential files with a checksum for each file. Resource backups cover disks and RAM separately. Restore requires explicit review, which grants no replay, data or GC authority. GC retires proven resources through durable inode deletion intents and atomic responsibility transfer.

Network none/proxy leaves the NIC off. Direct mode verifies instance-bound IPv4 CIDR/flow rules before enabling it; hostname filtering and credential injection require proxy. Secret versions live in the node-private credential store and are referenced by immutable version ID. Preview uses signed paths without per-sandbox browser origins. Recursive file watch, cross-node recovery, remote snapshot archives and gossip placement remain outside the implemented scope. See the [control contract](docs/haven-control.md) and [Sandbox contract](docs/sandbox-api.md).
