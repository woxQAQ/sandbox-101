# Haven / Loom

[中文](README.zh-CN.md) · English

A single-host microVM engine and sandbox service implementing the [resource architecture](docs/architecture.md) and [sandbox architecture](docs/sandbox-architecture.md). Start with the [documentation index](docs/README.md) for contracts and deployment.

Haven manages tenant and resource state in one SQLite database using a resource-centric state machine and background reconciler: golden builds, warm pools, leases, hibernation, checkpoints, fork, images, cleanup, and quota aggregation. Loom performs explicit Cloud Hypervisor, Linux, and filesystem effects without a control database. `havenctl` uses the business HTTP API; `havenctl admin` uses the same daemon's private management socket. The Rust guest separates Control (2046) and unprivileged Workload (2048) RPC; a small Rust PID 1 mounts the EROFS/ext4/OverlayFS root and execs systemd.

## Workspace

The repository is a single root Go module (`github.com/woxQAQ/haven`) plus an isolated `tools/` dev-tool module and a Rust Cargo workspace for the guest binaries. Only published public contracts and entrypoints live at the repository root; all Haven control-plane and Loom host-runtime packages live under `internal/`. `internal/application.App` wires `auth`, `tenant`, `image`, `sandbox`, `dataplane`, `gc`, and the startup/background `Reconciler` directly over `internal/store`.

| Directory | Responsibility |
|---|---|
| `cmd/{haven,havenctl}` | Daemon entrypoint (config, flags, `slog` setup) and business/admin CLI (flags, strict JSON file I/O) |
| `internal/{api,application,auth,tenant,store,sandbox,image,gc,dataplane,egress,config,errs,fsutil,syncutil,unixsock}` | Haven control plane: HTTP/UDS adapters, SQLite + credential store, resource lifecycle & reconciler, GC, egress proxy |
| `internal/loom/{types,storage,erofs,guest,net,ch}` | Explicit host effects: typed Cloud Hypervisor client & cgroup v2 launcher (`ch`), native netlink/nftables networking (`net`), OCI/EROFS materialization (`erofs`), unified Control/Workload vsock client (`guest`), and artifact storage (`storage`) |
| `guest/` | Rust guest binaries (`agent/`, `init/`, `systemd/`) |
| `image/` | Guest boot carrier (`boot/`), systemd OCI image build recipe (`Dockerfile`), and required Linux kernel config (`kernel.config`) |
| `protocol/` | Length-prefixed JSON+binary guest wire frame codec (`package protocol`) |
| `sdk/` | Business and management clients, guest RPC |
| `types/` | Shared wire data, including sanitized error payloads |
| `tools/` | Isolated `tools/go.mod` pinning `github.com/woxQAQ/go-tools` (`loong`, `structfmt`) and `sqlc` |

Daemon configuration and `slog` initialization live in `cmd/haven/{config,logging}.go`; CLI settings, flag parsing, and strict JSON I/O live in `cmd/havenctl/`. Shared file/env/flag decoding lives in `internal/config`.

## Build and local verification

Use Linux with Go matching `go.mod`, Rust/Cargo, and `just`. Scripts also need Bash, Python >=3.11, GNU coreutils, and ripgrep; guest packaging needs `readelf` and GNU `cpio`; lint and formatting need `golangci-lint`. Prepare these tools on `PATH`, or use the [optional Nix shell](nix/README.md).

```nu
just build
just test check test-race
just lint
just integration
```

Binaries go to `bin/{haven,havenctl}`. `just test`, `just check`, `just lint`, and `just test-race` cover Go packages across the root module (including unit tests under `internal/` and in-process control-plane component specs under `test/component/` using `test/fake`, `test/oci`, and `test/harness`) and the Rust guest workspace. `just integration` builds `bin/{haven,havenctl}` and the Rust Unix fixture, then runs the unprivileged cross-process suite under `test/integration/` (Go relay ↔ Rust agent RPC, plus black-box daemon/CLI protocols, writer exclusion, restart, GC, `doctor`, and offline backup/restore). None of these boot a VM.

`just check-loong` runs the pinned `loong` AST detector from `github.com/woxQAQ/go-tools` (checking long conditions and parameter lists) across project Go sources (excluding generated `dbgen` and `third_party/`). `just fmt` formats Go sources with `structfmt` and `golangci-lint fmt`, plus `cargo fmt`.

Haven's schema baseline (`internal/store/migrations/000000_baseline.up.sql`) is shared by runtime initialization and `sqlc.yaml`. After changing SQL queries or schema, run `just generate-sql` and `just check-sql`; generated bindings are checked in so ordinary builds do not need `sqlc`.

Quick `just test` may skip native EROFS tests when tools or ownership privileges are unavailable. `just test-native` sets `SANDBOX_REQUIRE_EROFS_TESTS=1` and runs `go test -race ./...` so missing native tools fail the run. Required tools include matching `mkfs.erofs`/`fsck.erofs` (>=1.9.4 and <2), `dump.erofs`, `umoci` 0.6.0, and a C compiler; full merged-layout ownership/xattr verification requires effective UID 0. See [native verification](docs/image-materialization.md#validation).

## HTTP and configuration

Haven serves business HTTP and a private management UDS. Files selected with `--config FILE` accept flat, hyphenated YAML/JSON/TOML keys. Precedence is explicit flags -> prefixed environment -> selected file -> defaults. Prefixes are `HAVEN_`, `HAVENCTL_`, and `HAVENCTL_ADMIN_`; `_CONFIG` selects a file. Unknown/null keys, invalid numeric bounds, incomplete TLS, and unknown flags are rejected.

```nu
haven --config /private/haven.yaml
with-env {HAVEN_LISTEN: "127.0.0.1:8888", HAVEN_LOG_FORMAT: "json"} {
    haven --config /private/haven.yaml
}
havenctl --config /private/havenctl.yaml --key claim-001 --request-file /private/claim.json claim
havenctl admin gc --config /private/havenctl-admin.yaml --dry-run
```

Mutation commands (`tenant`, `credentials`, `claim`, `build`, `configure`, `rollback`) and generic management `request` require `--request-file FILE`, while `renew`, `fork`, and `fork-checkpoint` accept it optionally (one JSON value, at most 1 MiB, no unknown fields; stdin is never read). `--key` supplies an optional `Idempotency-Key` header for retry deduplication. Daemon logs go to stderr; `--log-level` accepts `debug`/`info`/`warn`/`error` and `--log-format` accepts `text`/`json`.

Use `--init` only for the first start in a new empty private state directory. Full startup, HTTP, management, and recovery contracts are in [Haven control](docs/haven-control.md). Host deployment examples live in [deploy/host/](deploy/host/README.md) ([daemon config](deploy/host/haven.example.yaml), [systemd unit](deploy/host/haven.service)); run `havenctl --help` / `havenctl admin --help` for CLI options.

## Static guest and image

```nu
# Build the reproducible guest boot carrier (pinned Linux kernel + static sandbox-init/agent):
just boot-image
# Build the systemd guest OCI image on top of the boot carrier:
just image

# Or build/package standalone static guest binaries into build/guest/ (for VM E2E tests):
just guest
just package-guest /absolute/path/to/static-binaries
```

`image/boot/Dockerfile` builds the pinned guest kernel (`image/boot/kernel-version`, `image/boot/kernel-sha256`, `image/kernel.config`), static musl `sandbox-init` (`initramfs`), and `sandbox-agent` into a `scratch` carrier image (`guest-boot`), which `image/Dockerfile` consumes via `COPY --from=boot`. Export the resulting OCI layout and import it with `havenctl admin import --oci-layout PATH --digest DIGEST`. See the [guest contract](guest/README.md) and [host deployment guide](deploy/host/README.md) (including `haven --config /etc/haven/config.yaml --mode doctor` host preflight).

Default `layered-erofs-v1` shares immutable layer payloads. Explicit `merged-oci-erofs-v1` uses an isolated `umoci` materializer. Published digest/materialization identity is fixed; invalid data never silently falls back to another profile.

## Runtime integration checks

Read [runner inputs and boundaries](scripts/README.md) before native, cross-UID, or VM runs. Guest image tests need the pinned static VMM, matching kernel, complete guest systemd userspace, packaged guest, usable `/dev/kvm`, and namespaces/mappings. Artifact storage must expose matching `stat` and `/proc/PID/maps` device identities.

```nu
# L2 · Kernel / namespace boundary tests (no Haven daemon, no VM)
just kernel-capture-isolation
just kernel-host-policy

# L4 · Real-KVM / Cloud Hypervisor E2E suites
just e2e-guest-image /absolute/path/to/materials /absolute/path/to/rootfs
with-env {SANDBOX_RUNTIME_IO_MAX: $env.HAVEN_IO_MAX} {
    just e2e-runtime /absolute/path/to/materials /absolute/path/to/oci /private/new-runtime
}
```

`kernel-capture-isolation` and `kernel-host-policy` verify kernel-level isolation primitives (cross-UID capture, nftables/SNAT, and cgroup v2 hard limits) in fresh namespaces/delegated units without starting a VM. `e2e-guest-image` (`test/e2e/guestimage/`) boots both OCI layouts in Cloud Hypervisor and checks guest file metadata and snapshot COW recovery. `e2e-runtime` (`test/e2e/runtime/`) starts a private Haven daemon and exercises live restart adoption, full sandbox lifecycle, warm-pool reuse, direct virtio/TAP TCP, and HTTPS proxy + host-only secret injection. `just e2e-external` runs the sandbox lifecycle suite against a caller-provisioned deployment selected via `SANDBOX_E2E_*`. Missing required inputs fail the run. See [historical test results](docs/verification-history.md).

## Persistence and current boundaries

Mutating HTTP endpoints execute synchronously and return the resulting resource state directly; optional `Idempotency-Key` caches responses with a fixed request hash. On daemon restart, the reconciler probes live VMMs by PID + `start_time` + cgroup, adopts live instances, preserves state on uncertain probes (`ErrUnknown`), and isolates broken objects as `quarantined` without blocking startup or other tenants. Captures use independent disks and immutable RAM backings retained while clones reference them.

Offline metadata backup takes an exclusive writer lock, snapshots SQLite (`haven.db`), and writes a manifest with SHA-256 digests. Resource disks and RAM are backed up separately. GC reclaims tombstoned (`deleting`) and unreferenced artifacts after verifying no live process or reference holds them and confirming controlled-root path confinement without symlink escape.

Network `none`/`proxy` leaves the NIC off. `direct` mode verifies instance-bound IPv4 CIDR/flow rules before enabling the NIC; hostname filtering and credential injection require `proxy`. Secret values live only in the node-private `credentials/secrets/` directory (never in SQLite, backups, or the guest) and are referenced by immutable version ID. Preview uses signed paths without per-sandbox browser origins. File watch, cross-node recovery, remote snapshot archives, and gossip placement remain outside the implemented scope. See the [control contract](docs/haven-control.md) and [Sandbox contract](docs/sandbox-api.md).
